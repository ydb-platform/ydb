#include "kqp_opt_stat.h"
#include "kqp_opt_stat_kqp.h"

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/public/udf/udf_data_type.h>

#include "util/string/join.h"

#include <algorithm>
#include <cmath>

namespace NKikimr::NKqp {

using namespace NYql::NNodes;

namespace {
    /***
     * We maintain a white list of callables that we consider part of constant expressions
     * All other callables will not be evaluated
     */
    THashSet<TString> ConstantFoldingWhiteList = {
        "Concat", "Just", "Optional", "SafeCast", "AsList", "Size", "IfPresent",
        "+", "-", "*", "/", "%", ">", "<", ">=", "<=", "==", "!="};

    THashSet<TString> PgConstantFoldingWhiteList = {
        "PgResolvedOp", "PgResolvedCall", "PgCast", "PgConst", "PgArray", "PgType"};

    bool HasFlag(const TMaybeNode<TCoAtomList>& flags, TStringBuf flag) {
        if (!flags) {
            return false;
        }

        for (const auto& item : flags.Cast()) {
            if (item.StringValue() == flag) {
                return true;
            }
        }
        return false;
    }

    bool HasSettingValue(const TCoNameValueTupleList& settings, TStringBuf name, TStringBuf value) {
        for (const auto& setting : settings) {
            if (setting.Name().Value() != name) {
                continue;
            }

            if (const auto settingValue = setting.Value().Maybe<TCoAtom>()) {
                return settingValue.Cast().Value() == value;
            }
        }
        return false;
    }

    TMaybe<EJoinAlgoType> GetDqJoinBaseStatsAlgo(const TExprNode::TPtr& input) {
        if (auto dqJoin = TMaybeNode<TDqJoin>(input)) {
            return FromString<EJoinAlgoType>(dqJoin.Cast().JoinAlgo().StringValue());
        }

        if (TMaybeNode<TDqPhyMapJoin>(input) || TMaybeNode<TDqPhyScalarHashJoin>(input)) {
            return EJoinAlgoType::MapJoin;
        }

        if (auto graceJoin = TMaybeNode<TDqPhyGraceJoin>(input)) {
            return HasFlag(graceJoin.Cast().Flags().Maybe<TCoAtomList>(), "Broadcast")
                ? EJoinAlgoType::MapJoin
                : EJoinAlgoType::GraceJoin;
        }

        const auto hashJoin = TMaybeNode<TDqPhyHashJoin>(input);
        const auto blockHashJoin = TMaybeNode<TDqPhyBlockHashJoin>(input);
        if (hashJoin || blockHashJoin) {
            const auto settings = hashJoin ? hashJoin.Cast().Settings() : blockHashJoin.Cast().Settings();
            return HasSettingValue(settings, "BuildSide", "Left")
                ? EJoinAlgoType::ReverseBlockJoin
                : EJoinAlgoType::GraceJoin;
        }

        return Nothing();
    }

    const THashSet<TString> UdfBlackList = {
        "Knn.ApplyRemoteEmbedder",
        "RandomNumber",
        "Random",
        "RandomUuid",
        "Now",
        "CurrentUtcDate",
        "CurrentUtcDatetime",
        "CurrentUtcTimestamp"
    };

    bool IsBlockedUdf(const TExprNode& udf) {
        const auto name = udf.Head().Content();
        return AnyOf(UdfBlackList, [name](const auto& pattern) {
            return name.find(pattern) != TStringBuf::npos;
        });
    }

    // A UDF can take value inputs on the callee itself. For instance, Re2 stores
    // its pattern and options in a tuple, separate from the text passed to Apply.
    bool IsConstantRunConfig(const TExprNode::TPtr& value, const TUdfFoldingCheck& canFoldUdfs) {
        if (value->IsCallable({"Void", "Nothing", "Null"})) {
            return true;
        }
        if (value->IsList() || value->IsCallable("Just")) {
            return AllOf(value->Children(), [&](const auto& item) { return IsConstantRunConfig(item, canFoldUdfs); });
        }
        if (value->IsCallable("AsStruct")) {
            return AllOf(value->Children(), [&](const auto& field) { return IsConstantRunConfig(field->TailPtr(), canFoldUdfs); });
        }
        return IsConstantExpr(value, true, canFoldUdfs);
    }

    bool IsConstantUdf(const TExprNode::TPtr& input, const TUdfFoldingCheck& canFoldUdfs) {
        if (!TCoApply::Match(input.Get()) || !input->Head().IsCallable("Udf")) {
            return false;
        }

        if (canFoldUdfs) {
            if (!canFoldUdfs(input)) {
                return false;
            }
            const auto config = TCoUdf(input->HeadPtr()).RunConfigValue();
            if (config && !IsConstantRunConfig(config.Cast().Ptr(), canFoldUdfs)) {
                return false;
            }
        } else if (IsBlockedUdf(input->Head())) {
            return false;
        }

        return AllOf(input->Children().Slice(1), [&](const auto& arg) {
            return arg->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Type || IsConstantExpr(arg, true, canFoldUdfs);
        });
    }

    bool IsConstantExprPg(const TExprNode::TPtr& input) {
        if (input->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Pg) {
            if (input->IsCallable("PgConst")) {
                return true;
            }
        }
        if (TMaybeNode<TCoAtom>(input)) {
            return true;
        }
        if (input->IsCallable(PgConstantFoldingWhiteList) || input->IsList()) {
            for (size_t i = 0; i < input->ChildrenSize(); i++) {
                auto callableInput = input->Child(i);
                if (callableInput->IsLambda() && !IsConstantExprPg(callableInput->Child(1))) {
                    return false;
                }
                if (!callableInput->IsCallable("PgType") && !IsConstantExprPg(callableInput)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    bool IsConstantMapInput(const TExprNode::TPtr& source, const TUdfFoldingCheck& canFoldUdfs) {
        if (IsConstantExpr(source, true, canFoldUdfs)) {
            return true;
        }

        // DateTime::Parse(format)(text) produces a resource. Evaluate the
        // nested application only as part of the enclosing Map or FlatMap.
        return source->IsCallable("Apply") && source->ChildrenSize() == 2 &&
            IsConstantUdf(source->HeadPtr(), canFoldUdfs) && IsConstantExpr(source->TailPtr(), true, canFoldUdfs);
    }

    bool IsSuitableToFoldFlatMap(const TExprNode::TPtr& input, const TUdfFoldingCheck& canFoldUdfs) {
        if (!TCoFlatMap::Match(input.Get()) && !TCoMap::Match(input.Get())) {
            return false;
        }

        const auto lambda = input->ChildPtr(1);
        if (!IsConstantMapInput(input->HeadPtr(), canFoldUdfs) || !IsPureIsolatedLambda(*lambda)
            || (canFoldUdfs && !canFoldUdfs(lambda))) {
            return false;
        }

        // A map over a constant can still capture a row column or a query
        // parameter. Only arguments bound inside this lambda are available.
        NYql::TNodeSet boundArgs;
        return !NYql::FindNode(lambda, [&](const TExprNode::TPtr& node) {
            if (node->IsArguments()) {
                for (const auto& arg : node->Children()) {
                    boundArgs.insert(arg.Get());
                }
            }
            if (node->IsArgument()) {
                return !boundArgs.contains(node.Get());
            }
            if (!canFoldUdfs && node->IsCallable("Udf")) {
                return IsBlockedUdf(*node);
            }
            return node->IsCallable("Parameter") || (!canFoldUdfs && node->IsCallable(UdfBlackList));
        });
    }

    TString RemoveAliases(TString attributeName) {
        if (auto idx = attributeName.find('.'); idx != TString::npos) {
            return attributeName.substr(idx+1);
        }
        return attributeName;
    }

    TString ExtractAlias(TString attributeName) {
        if (auto idx = attributeName.find('.'); idx != TString::npos) {
            auto substr = attributeName.substr(0, idx);
            if (auto idx2 = substr.find('.'); idx != TString::npos) {
                substr = substr.substr(idx2+1);
            }
            return substr;
        }
        return TString();
    }

    TVector<TString> InferLabels(std::shared_ptr<TOptimizerStatistics>& stats, TCoAtomList joinColumns) {
        if(stats->Labels) {
            return *stats->Labels;
        }

        if (!joinColumns.Size()) {
            return TVector<TString>();
        }

        auto fullColumnName = joinColumns.Item(0).StringValue();
        for (size_t i = 0; i < fullColumnName.size(); i++) {
            if (fullColumnName[i]=='.') {
                fullColumnName = fullColumnName.substr(0, i);
            }
            else if (i == fullColumnName.size() - 1) {
                return TVector<TString>();
            }
        }

        auto res = TVector<TString>();
        res.push_back(fullColumnName);
        return res;
    }

    TVector<TString> UnionLabels(TVector<TString>& leftLabels, TVector<TString>& rightLabels) {
        auto res = TVector<TString>();
        res.insert(res.begin(), leftLabels.begin(), leftLabels.end());
        res.insert(res.end(), rightLabels.begin(), rightLabels.end());
        return res;
    }

    double AggregateSelectivity(std::shared_ptr<TOptimizerStatistics> aggStats, TVector<TString> strKeys) {
        if (aggStats->KeyColumns) {
            bool isPrefix = true;
            bool isKey = false;

            size_t i=0;
            for (; i<aggStats->KeyColumns->Data.size(); i++) {
                if (i == strKeys.size()) {
                    break;
                }
                if (aggStats->KeyColumns->Data[i] != strKeys[i]){
                    isPrefix = false;
                    break;
                }
            }

            if (i == aggStats->KeyColumns->Data.size()) {
                isKey = true;
            }

            if (isKey) {
                return 1.0;
            }
            if (isPrefix) {
                return 0.1;
            }
        }

        return 0.7;
    }

}

std::optional<TDistinctKeyEstimate> EstimateDistinctKeys(const TOptimizerStatistics& input, const TString& key) {
    if (!input.ColumnStatistics || input.Nrows <= 0. || input.ByteSize <= 0.) {
        return std::nullopt;
    }
    const auto* column = input.ColumnStatistics->Data.FindPtr(key);
    const auto ndv = column ? column->GetDistinctCount() : std::nullopt;
    if (!ndv || *ndv <= 0.) {
        return std::nullopt;
    }

    // Allow one group for NULL. The input may already have been filtered.
    const double rows = std::min(input.Nrows, std::ceil(*ndv) + 1);
    // Only the key survives grouping. For variable-width keys we lack a
    // per-column width estimate, so fall back to the average input row.
    const auto slot = NYql::NUdf::FindDataSlot(column->Type);
    const auto width = slot ? NYql::NUdf::GetDataTypeInfo(*slot).FixedSize : 0;
    return TDistinctKeyEstimate{
        .Nrows = rows,
        .ByteSize = rows * (width ? width : input.ByteSize / input.Nrows),
        .HashCost = input.Nrows,
    };
}

std::shared_ptr<TOptimizerStatistics> ApplyRowsHints(
    std::shared_ptr<TOptimizerStatistics>& inputStats,
    TVector<TString>& labels,
    TCardinalityHints hints
) {

        if (labels.size() != 1) {
            return inputStats;
        }

        for (auto h : hints.Hints) {
            if (h.JoinLabels.size() == 1 && h.JoinLabels == labels) {
                auto outputStats = std::make_shared<TOptimizerStatistics>(
                    inputStats->Type,
                    h.ApplyHint(inputStats->Nrows),
                    inputStats->Ncols,
                    inputStats->ByteSize,
                    inputStats->Cost,
                    inputStats->KeyColumns,
                    inputStats->ColumnStatistics,
                    inputStats->StorageType);
                outputStats->Labels = inputStats->Labels;
                return outputStats;
            }
        }
        return inputStats;
}

std::shared_ptr<TOptimizerStatistics> ApplyBytesHints(
    std::shared_ptr<TOptimizerStatistics>& inputStats,
    TVector<TString>& labels,
    TCardinalityHints hints
) {

        if (labels.size() != 1) {
            return inputStats;
        }

        for (auto h : hints.Hints) {
            if (h.JoinLabels.size() == 1 && h.JoinLabels == labels) {
                auto outputStats = std::make_shared<TOptimizerStatistics>(
                    inputStats->Type,
                    inputStats->Nrows,
                    inputStats->Ncols,
                    h.ApplyHint(inputStats->ByteSize),
                    inputStats->Cost,
                    inputStats->KeyColumns,
                    inputStats->ColumnStatistics,
                    inputStats->StorageType);
                outputStats->Labels = inputStats->Labels;
                return outputStats;
            }
        }
        return inputStats;
}

TCardinalityHints::TCardinalityHint* FindCardHint(TVector<TString>& labels, TCardinalityHints& hints) {
    THashSet<TString> labelsSet;
    labelsSet.insert(labels.begin(), labels.end());

    for (auto & h: hints.Hints ) {
        THashSet<TString> hintLabels;
        hintLabels.insert(h.JoinLabels.begin(), h.JoinLabels.end());
        if (labelsSet == hintLabels) {
            return &h;
        }
    }

    return nullptr;
}

TCardinalityHints::TCardinalityHint* FindBytesHint(TVector<TString>& labels, TCardinalityHints& hints) {
    THashSet<TString> labelsSet;
    labelsSet.insert(labels.begin(), labels.end());

    for (auto & h: hints.Hints ) {
        THashSet<TString> hintLabels;
        hintLabels.insert(h.JoinLabels.begin(), h.JoinLabels.end());
        if (labelsSet == hintLabels) {
            return &h;
        }
    }

    return nullptr;
}

/**
 * Compute statistics for map join
 * FIX: Currently we treat all join the same from the cost perspective, need to refine cost function
 */
void InferStatisticsForMapJoin(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats, const NKikimr::NKqp::IProviderContext& ctx, TOptimizerHints hints) {

    auto inputNode = TExprBase(input);
    auto join = inputNode.Cast<TCoMapJoinCore>();

    auto leftArg = join.LeftInput();
    auto rightArg = join.RightDict();

    auto leftStats = kqpStats->GetStats(leftArg.Raw());
    auto rightStats = kqpStats->GetStats(rightArg.Raw());

    if (!leftStats || !rightStats) {
        return;
    }

    auto leftLabels = InferLabels(leftStats, join.LeftKeysColumnNames());
    auto rightLabels = InferLabels(rightStats, join.RightKeysColumnNames());

    leftStats = ApplyRowsHints(leftStats, leftLabels, *hints.CardinalityHints);
    rightStats = ApplyRowsHints(rightStats, rightLabels, *hints.CardinalityHints);

    leftStats = ApplyBytesHints(leftStats, leftLabels, *hints.BytesHints);
    rightStats = ApplyBytesHints(rightStats, rightLabels, *hints.BytesHints);

    TVector<TJoinColumn> leftJoinKeys;
    TVector<TJoinColumn> rightJoinKeys;

    for (size_t i=0; i<join.LeftKeysColumnNames().Size(); i++) {
        auto alias = ExtractAlias(join.LeftKeysColumnNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.LeftKeysColumnNames().Item(i).StringValue());
        leftJoinKeys.push_back(TJoinColumn(alias, attrName));
    }
    for (size_t i=0; i<join.RightKeysColumnNames().Size(); i++) {
        auto alias = ExtractAlias(join.RightKeysColumnNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.RightKeysColumnNames().Item(i).StringValue());
        rightJoinKeys.push_back(TJoinColumn(alias, attrName));
    }

    auto unionOfLabels = UnionLabels(leftLabels, rightLabels);
    auto resStats = std::make_shared<TOptimizerStatistics>(
        ctx.ComputeJoinStatsV2(
            *leftStats,
            *rightStats,
            leftJoinKeys,
            rightJoinKeys,
            EJoinAlgoType::MapJoin,
            ConvertToJoinKind(join.JoinKind().StringValue()),
            FindCardHint(unionOfLabels, *hints.CardinalityHints),
            false,
            false,
            FindBytesHint(unionOfLabels, *hints.BytesHints)
        )
    );
    resStats->Labels = std::make_shared<TVector<TString>>();
    resStats->Labels->insert(resStats->Labels->begin(), unionOfLabels.begin(), unionOfLabels.end());
    kqpStats->SetStats(join.Raw(), resStats);
    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for MapJoin: " << resStats->ToString();
}

/**
 * Compute statistics for grace join
 * FIX: Currently we treat all join the same from the cost perspective, need to refine cost function
 */
void InferStatisticsForGraceJoin(
    const TExprNode::TPtr& input,
    TKqpStatsStore* kqpStats,
    const NKikimr::NKqp::IProviderContext& ctx,
    TOptimizerHints hints,
    TShufflingOrderingsByJoinLabels* shufflingOrderingsByJoinLabels
) {
    auto inputNode = TExprBase(input);
    auto join = inputNode.Cast<TCoGraceJoinCore>();

    auto leftArg = join.LeftInput();
    auto rightArg = join.RightInput();

    auto leftStats = kqpStats->GetStats(leftArg.Raw());
    auto rightStats = kqpStats->GetStats(rightArg.Raw());

    if (!leftStats || !rightStats) {
        return;
    }

    auto leftLabels = InferLabels(leftStats, join.LeftKeysColumnNames());
    auto rightLabels = InferLabels(rightStats, join.RightKeysColumnNames());

    leftStats = ApplyRowsHints(leftStats, leftLabels, *hints.CardinalityHints);
    rightStats = ApplyRowsHints(rightStats, rightLabels, *hints.CardinalityHints);

    leftStats = ApplyBytesHints(leftStats, leftLabels, *hints.BytesHints);
    rightStats = ApplyBytesHints(rightStats, rightLabels, *hints.BytesHints);

    TVector<TJoinColumn> leftJoinKeys;
    TVector<TJoinColumn> rightJoinKeys;

    for (size_t i=0; i<join.LeftKeysColumnNames().Size(); i++) {
        auto alias = ExtractAlias(join.LeftKeysColumnNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.LeftKeysColumnNames().Item(i).StringValue());
        leftJoinKeys.push_back(TJoinColumn(alias, attrName));
    }
    for (size_t i=0; i<join.RightKeysColumnNames().Size(); i++) {
        auto alias = ExtractAlias(join.RightKeysColumnNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.RightKeysColumnNames().Item(i).StringValue());
        rightJoinKeys.push_back(TJoinColumn(alias, attrName));
    }

    auto unionOfLabels = UnionLabels(leftLabels, rightLabels);

    auto joinAlgo = EJoinAlgoType::GraceJoin;
    for (size_t i=0; i<join.Flags().Size(); i++) {
        if (join.Flags().Item(i).StringValue() == "Broadcast") {
            joinAlgo = EJoinAlgoType::MapJoin;
            break;
        }
    }

    auto resStats = std::make_shared<TOptimizerStatistics>(
            ctx.ComputeJoinStatsV2(
                *leftStats,
                *rightStats,
                leftJoinKeys,
                rightJoinKeys,
                joinAlgo,
                ConvertToJoinKind(join.JoinKind().StringValue()),
                FindCardHint(unionOfLabels, *hints.CardinalityHints),
                join.LeftInput().Maybe<TDqCnHashShuffle>().IsValid(),
                join.RightInput().Maybe<TDqCnHashShuffle>().IsValid(),
                FindBytesHint(unionOfLabels, *hints.BytesHints)
            )
        );

    resStats->Labels = std::make_shared<TVector<TString>>();
    resStats->Labels->insert(resStats->Labels->begin(), unionOfLabels.begin(), unionOfLabels.end());

    if (shufflingOrderingsByJoinLabels) {
        auto maybeShufflingOrdering = shufflingOrderingsByJoinLabels->GetShufflingOrderigsByJoinLabels(unionOfLabels);
        if (maybeShufflingOrdering) {
            resStats->LogicalOrderings = *maybeShufflingOrdering;
        }
    }

    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for GraceJoin with labels: " << "[" << JoinSeq(", ", unionOfLabels) << "]" << ", stats: " << resStats->ToString();
    kqpStats->SetStats(join.Raw(), std::move(resStats));
}

void InferStatisticsForBlockHashJoin(
    const TExprNode::TPtr& input,
    TKqpStatsStore* kqpStats,
    const NKikimr::NKqp::IProviderContext& ctx,
    TOptimizerHints hints
) {
    auto inputNode = TExprBase(input);
    auto join = inputNode.Cast<TDqBlockHashJoinCore>();

    auto leftArg = join.LeftInput();
    auto rightArg = join.RightInput();

    auto leftStats = kqpStats->GetStats(leftArg.Raw());
    auto rightStats = kqpStats->GetStats(rightArg.Raw());

    if (!leftStats || !rightStats) {
        return;
    }

    auto leftLabels = InferLabels(leftStats, join.LeftKeysColumnNames());
    auto rightLabels = InferLabels(rightStats, join.RightKeysColumnNames());

    leftStats = ApplyRowsHints(leftStats, leftLabels, *hints.CardinalityHints);
    rightStats = ApplyRowsHints(rightStats, rightLabels, *hints.CardinalityHints);

    leftStats = ApplyBytesHints(leftStats, leftLabels, *hints.BytesHints);
    rightStats = ApplyBytesHints(rightStats, rightLabels, *hints.BytesHints);

    TVector<TJoinColumn> leftJoinKeys;
    TVector<TJoinColumn> rightJoinKeys;

    for (size_t i = 0; i < join.LeftKeysColumnNames().Size(); i++) {
        auto alias = ExtractAlias(join.LeftKeysColumnNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.LeftKeysColumnNames().Item(i).StringValue());
        leftJoinKeys.push_back(TJoinColumn(alias, attrName));
    }
    for (size_t i = 0; i < join.RightKeysColumnNames().Size(); i++) {
        auto alias = ExtractAlias(join.RightKeysColumnNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.RightKeysColumnNames().Item(i).StringValue());
        rightJoinKeys.push_back(TJoinColumn(alias, attrName));
    }

    auto unionOfLabels = UnionLabels(leftLabels, rightLabels);

    auto resStats = std::make_shared<TOptimizerStatistics>(
        ctx.ComputeJoinStatsV2(
            *leftStats,
            *rightStats,
            leftJoinKeys,
            rightJoinKeys,
            EJoinAlgoType::GraceJoin,
            ConvertToJoinKind(join.JoinKind().StringValue()),
            FindCardHint(unionOfLabels, *hints.CardinalityHints),
            join.LeftInput().Maybe<TDqCnHashShuffle>().IsValid(),
            join.RightInput().Maybe<TDqCnHashShuffle>().IsValid(),
            FindBytesHint(unionOfLabels, *hints.BytesHints)
        )
    );

    resStats->Labels = std::make_shared<TVector<TString>>();
    resStats->Labels->insert(resStats->Labels->begin(), unionOfLabels.begin(), unionOfLabels.end());

    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for BlockHashJoin with labels: " << "[" << JoinSeq(", ", unionOfLabels) << "]" << ", stats: " << resStats->ToString();
    kqpStats->SetStats(join.Raw(), std::move(resStats));
}

/**
 * Infer statistics for DqJoin
 * DqJoin is an intermediary join representantation in Dq
 */
void InferStatisticsForDqJoinBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats, const NKikimr::NKqp::IProviderContext& ctx, TOptimizerHints hints) {
    if (auto stats = kqpStats->GetStats(TExprBase(input).Raw())) {
        return;
    }

    auto inputNode = TExprBase(input);
    auto join = inputNode.Cast<TDqJoinBase>();

    auto leftArg = join.LeftInput();
    auto rightArg = join.RightInput();

    auto leftStats = kqpStats->GetStats(leftArg.Raw());
    auto rightStats = kqpStats->GetStats(rightArg.Raw());

    if (!leftStats || !rightStats) {
        return;
    }

    const auto maybeJoinAlgo = GetDqJoinBaseStatsAlgo(input);
    if (!maybeJoinAlgo || (*maybeJoinAlgo == EJoinAlgoType::Undefined && join.JoinType().StringValue() != "Cross" /* we don't set any join algo to cross join */)) {
        return;
    }
    const auto joinAlgo = *maybeJoinAlgo;

    auto leftLabels = InferLabels(leftStats, join.LeftJoinKeyNames());
    auto rightLabels = InferLabels(rightStats, join.RightJoinKeyNames());

    leftStats = ApplyRowsHints(leftStats, leftLabels, *hints.CardinalityHints);
    rightStats = ApplyRowsHints(rightStats, rightLabels, *hints.CardinalityHints);

    leftStats = ApplyBytesHints(leftStats, leftLabels, *hints.BytesHints);
    rightStats = ApplyBytesHints(rightStats, rightLabels, *hints.BytesHints);

    TVector<TJoinColumn> leftJoinKeys;
    TVector<TJoinColumn> rightJoinKeys;

    for (size_t i=0; i<join.LeftJoinKeyNames().Size(); i++) {
        auto alias = ExtractAlias(join.LeftJoinKeyNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.LeftJoinKeyNames().Item(i).StringValue());
        leftJoinKeys.push_back(TJoinColumn(alias, attrName));
    }
    for (size_t i=0; i<join.RightJoinKeyNames().Size(); i++) {
        auto alias = ExtractAlias(join.RightJoinKeyNames().Item(i).StringValue());
        auto attrName = RemoveAliases(join.RightJoinKeyNames().Item(i).StringValue());
        rightJoinKeys.push_back(TJoinColumn(alias, attrName));
    }

    auto unionOfLabels = UnionLabels(leftLabels, rightLabels);

    auto resStats = std::make_shared<TOptimizerStatistics>(
            ctx.ComputeJoinStatsV2(
                *leftStats,
                *rightStats,
                leftJoinKeys,
                rightJoinKeys,
                joinAlgo,
                ConvertToJoinKind(join.JoinType().StringValue()),
                FindCardHint(unionOfLabels, *hints.CardinalityHints),
                false,
                false,
                FindBytesHint(unionOfLabels, *hints.BytesHints)
            )
        );

    resStats->Labels = std::make_shared<TVector<TString>>();
    resStats->Labels->insert(resStats->Labels->begin(), unionOfLabels.begin(), unionOfLabels.end());

    if (auto maybeMapJoin = TMaybeNode<TDqPhyMapJoin>(inputNode.Raw())) {
        resStats->SortingOrderings = leftStats->SortingOrderings;
    }

    kqpStats->SetStats(join.Raw(), resStats);
    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for DqJoin: " << resStats->ToString();
}

/**
 * Infer statistics for DqSource
 *
 * We just pass up the statistics from the Settings of the DqSource
 */
void InferStatisticsForDqSource(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto dqSource = inputNode.Cast<TDqSource>();
    auto inputStats = kqpStats->GetStats(dqSource.Settings().Raw());
    if (!inputStats) {
        return;
    }

    kqpStats->SetStats(input.Get(), inputStats);
}

/**
 * For Flatmap we check the input and fetch the statistcs and cost from below
 * Then we analyze the filter predicate and compute it's selectivity and apply it
 * to the result.
 *
 * If this flatmap's lambda is a join, we propagate the join result as the output of FlatMap
 */
void InferStatisticsForFlatMap(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {

    auto inputNode = TExprBase(input);
    auto flatmap = inputNode.Cast<TCoFlatMapBase>();
    auto flatmapInput = flatmap.Input();
    auto inputStats = kqpStats->GetStats(flatmapInput.Raw());

    if (! inputStats ) {
        return;
    }

    if (IsPredicateFlatMap(flatmap.Lambda().Body().Ref())) {
        // Selectivity is the fraction of tuples that are selected by this predicate
        // Currently we just set the number to 10% before we have statistics and parse
        // the predicate

        double selectivity = TPredicateSelectivityComputer(inputStats).Compute(flatmap.Lambda().Body());

        auto outputStats = TOptimizerStatistics(
            inputStats->Type,
            inputStats->Nrows * selectivity,
            inputStats->Ncols,
            inputStats->ByteSize * selectivity,
            inputStats->Cost,
            inputStats->KeyColumns,
            inputStats->ColumnStatistics,
            inputStats->StorageType
        );

        outputStats.SortingOrderings = inputStats->SortingOrderings;
        outputStats.ShuffledByColumns = inputStats->ShuffledByColumns;
        outputStats.LogicalOrderings = inputStats->LogicalOrderings;
        outputStats.SourceTableName = inputStats->SourceTableName;
        outputStats.Aliases = inputStats->Aliases;
        outputStats.Labels = inputStats->Labels;
        outputStats.Selectivity *= (inputStats->Selectivity * selectivity);

        kqpStats->SetStats(input.Get(), std::make_shared<TOptimizerStatistics>(std::move(outputStats)) );
    }
    else if (flatmap.Lambda().Body().Maybe<TCoMapJoinCore>() ||
            flatmap.Lambda().Body().Maybe<TCoMap>().Input().Maybe<TCoMapJoinCore>() ||
            flatmap.Lambda().Body().Maybe<TCoJoinDict>() ||
            flatmap.Lambda().Body().Maybe<TCoMap>().Input().Maybe<TCoJoinDict>() ||
            flatmap.Lambda().Body().Maybe<TCoGraceJoinCore>() ||
            flatmap.Lambda().Body().Maybe<TCoMap>().Input().Maybe<TCoGraceJoinCore>()){

        kqpStats->SetStats(input.Get(), kqpStats->GetStats(flatmap.Lambda().Body().Raw()));
    }
    else {
        kqpStats->SetStats(input.Get(), kqpStats->GetStats(flatmapInput.Raw()));
    }
}

/**
 * For Filter we check the input and fetch the statistcs and cost from below
 * Then we analyze the filter predicate and compute it's selectivity and apply it
 * to the result, just like in FlatMap, except we check for a specific pattern:
 * If the filter's lambda is an Exists callable with a Member callable, we set the
 * selectivity to 1 to be consistent with SkipNullMembers in the logical plan
 */
void InferStatisticsForFilter(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {

    auto inputNode = TExprBase(input);
    auto filter = inputNode.Cast<TCoFilterBase>();
    auto filterInput = filter.Input();
    auto inputStats = kqpStats->GetStats(filterInput.Raw());

    if (!inputStats){
        return;
    }

    // Selectivity is the fraction of tuples that are selected by this predicate
    // Currently we just set the number to 10% before we have statistics and parse
    // the predicate
    auto filterBody = filter.Lambda().Body();
    double selectivity = TPredicateSelectivityComputer(inputStats).Compute(filterBody);

    auto outputStats = TOptimizerStatistics(
        inputStats->Type,
        inputStats->Nrows * selectivity,
        inputStats->Ncols,
        inputStats->ByteSize * selectivity,
        inputStats->Cost,
        inputStats->KeyColumns,
        inputStats->ColumnStatistics,
        inputStats->StorageType
    );
    outputStats.SortingOrderings = inputStats->SortingOrderings;
    outputStats.ShuffledByColumns = inputStats->ShuffledByColumns;
    outputStats.TableAliases = inputStats->TableAliases;
    outputStats.Aliases = inputStats->Aliases;
    outputStats.SourceTableName = inputStats->SourceTableName;

    outputStats.Selectivity *= (selectivity * inputStats->Selectivity);
    outputStats.Labels = inputStats->Labels;

    kqpStats->SetStats(input.Get(), std::make_shared<TOptimizerStatistics>(std::move(outputStats)) );
}

/**
 * Infer statistics and costs for SkipNullMembers
 * We don't have a good idea at this time how many nulls will be discarded, so we just return the
 * input statistics.
 */
void InferStatisticsForSkipNullMembers(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {

    auto inputNode = TExprBase(input);
    auto skipNullMembers = inputNode.Cast<TCoSkipNullMembers>();
    auto skipNullMembersInput = skipNullMembers.Input();

    auto inputStats = kqpStats->GetStats(skipNullMembersInput.Raw());
    if (!inputStats) {
        return;
    }

    kqpStats->SetStats( input.Get(), inputStats );
}

void InferStatisticsForExtendBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto unionAll = inputNode.Cast<TCoExtendBase>();

    auto stats = std::make_shared<TOptimizerStatistics>();
    for (const auto& input: input->Children()) {
        if (auto inputStats = kqpStats->GetStats(input.Get())) {
            stats->Nrows += inputStats->Nrows;
            stats->ByteSize += inputStats->ByteSize;
            stats->Cost += inputStats->Cost;
        }
    }

    if (kqpStats && kqpStats->ShufflingsFSM) {
        stats->LogicalOrderings = kqpStats->ShufflingsFSM->CreateState();
    }
    kqpStats->SetStats( input.Get(), std::move(stats) );
}

/**
 * Infer statistics and costs for AggregateCombine
 * We just return the input statistics.
*/
void InferStatisticsForAggregateBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {

    auto inputNode = TExprBase(input);
    auto agg = inputNode.Cast<TCoAggregateBase>();
    auto aggInput = agg.Input();

    auto inputStats = kqpStats->GetStats(aggInput.Raw());
    if (!inputStats) {
        return;
    }

    auto aggStats = std::make_shared<TOptimizerStatistics>(*inputStats);

    aggStats->TableAliases = inputStats->TableAliases;
    aggStats->Aliases = inputStats->Aliases;

    TSimpleSharedPtr<TOrderingsStateMachine> shufflingsFSM = kqpStats ? kqpStats->ShufflingsFSM : nullptr;
    auto orderingInfo = GetAggregationBaseShuffleOrderingInfo(agg, shufflingsFSM, inputStats->TableAliases.Get());
    aggStats->ShufflingOrderingIdx = orderingInfo.OrderingIdx;
    if (shufflingsFSM) {
        aggStats->LogicalOrderings = shufflingsFSM->CreateState(orderingInfo.OrderingIdx);
    }

    TVector<TString> strKeys;
    strKeys.reserve(agg.Keys().Size());
    for (const auto& key: agg.Keys()) {
        strKeys.push_back(key.StringValue());
    }

    double selectivity = AggregateSelectivity(aggStats, strKeys);
    if (strKeys.empty()) {
        double rowBytes = aggStats->Nrows > 0.0 ? aggStats->ByteSize / aggStats->Nrows : aggStats->ByteSize;
        aggStats->Nrows = 1.0;
        aggStats->ByteSize = rowBytes;
        aggStats->Selectivity = 1.0;
        aggStats->Type = EStatisticsType::Constant;
    } else {
        aggStats->Nrows = aggStats->Nrows * selectivity;
        aggStats->ByteSize = aggStats->ByteSize * selectivity;
    }

    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for AggregateBase with keys: " << JoinSeq(", ", strKeys) << ", with stats: " << aggStats->ToString();
    kqpStats->SetStats(input.Get(), std::move(aggStats));
}

/**
 * Infer statistics and costs for AggregateMergeFinalize
 * Just return input stats
*/
void InferStatisticsForAggregateMergeFinalize(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {

    auto inputNode = TExprBase(input);
    auto agg = inputNode.Cast<TCoAggregateMergeFinalize>();
    auto aggInput = agg.Input();

    auto inputStats = kqpStats->GetStats(aggInput.Raw() );
    if (!inputStats) {
        return;
    }

      auto aggStats = std::make_shared<TOptimizerStatistics>(*inputStats);

    TVector<TString> strKeys;
    strKeys.reserve(agg.Keys().Size());
    for (const auto& key: agg.Keys()) {
        strKeys.push_back(key.StringValue());
    }

    double selectivity = AggregateSelectivity(aggStats, strKeys);
    if (strKeys.empty()) {
        double rowBytes = aggStats->Nrows > 0.0 ? aggStats->ByteSize / aggStats->Nrows : aggStats->ByteSize;
        aggStats->Nrows = 1.0;
        aggStats->ByteSize = rowBytes;
        aggStats->Type = EStatisticsType::Constant;
    } else {
        aggStats->Nrows = aggStats->Nrows * selectivity;
        aggStats->ByteSize = aggStats->ByteSize * selectivity;
    }

    kqpStats->SetStats( input.Get(), aggStats );
}

void InferStatisticsForCombiner(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto agg = inputNode.Cast<TCoWideCombiner>();
    auto aggInput = agg.Input();

    auto inputStats = kqpStats->GetStats(aggInput.Raw() );
    if (!inputStats) {
        return;
    }

    auto aggStats = std::make_shared<TOptimizerStatistics>(*inputStats);
    aggStats->Nrows = aggStats->Nrows / 7.0;
    aggStats->ByteSize = aggStats->ByteSize / 7.0;

    YQL_CLOG(TRACE, CoreDq) << "Stats for aggregatem, Nrows: " << aggStats->Nrows;

    kqpStats->SetStats( input.Get(), aggStats );
}

void InferStatisticsForAsList(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    double nRows = input->ChildrenSize();
    int nAttrs = 5;
    if (input->ChildrenSize() && input->Child(0)->IsCallable("AsStruct")) {
        nAttrs = input->Child(0)->ChildrenSize();
    }
    auto outputStats = std::make_shared<TOptimizerStatistics>(
        EStatisticsType::BaseTable, nRows, nAttrs, nRows*nAttrs, 0.0);
    outputStats->StorageType = EStorageType::RowStorage;
    kqpStats->SetStats(input.Get(), outputStats);
}

/***
 * Infer statistics for a list of structs
 */
bool InferStatisticsForListParam(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto param = TCoParameter(input);
    if (param.Name().Maybe<TCoAtom>()) {
        auto atom = param.Name().Cast<TCoAtom>();
        if (atom.Value().StartsWith("%kqp%tx_result_binding")) {
            return false;
        }
    }

    if (auto maybeListType = param.Type().Maybe<TCoListType>()) {
        auto itemType = maybeListType.Cast().ItemType();
        if (auto maybeStructType = itemType.Maybe<TCoStructType>()) {
            int nRows = 100;
            int nAttrs = maybeStructType.Cast().Ptr()->ChildrenSize();
            auto resStats = std::make_shared<TOptimizerStatistics>(EStatisticsType::BaseTable, nRows, nAttrs, nRows*nAttrs, 0.0);
            resStats->StorageType = EStorageType::RowStorage;
            kqpStats->SetStats(input.Get(), resStats);
        }
    }
    return true;
}

/***
 * For callables that include lambdas, we want to propagate the statistics from lambda's input to its argument, so
 * that the operators inside lambda receive the correct statistics
*/
void PropagateStatisticsToLambdaArgument(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {

    if (input->ChildrenSize()<2) {
        return;
    }

    auto callableInput = input->ChildRef(0);

    // Iterate over all children except for the input
    // Check if the child is a lambda and propagate the statistics into it
    for (size_t i=1; i<input->ChildrenSize(); i++) {
        auto maybeLambda = TExprBase(input->ChildRef(i));
        if (!maybeLambda.Maybe<TCoLambda>()) {
            continue;
        }

        auto lambda = maybeLambda.Cast<TCoLambda>();
        if (!lambda.Args().Size()){
            continue;
        }

        // If the input to the callable is a list, then lambda also takes a list of arguments
        // So we need to propagate corresponding arguments

        if (callableInput->IsList()){
            // Only propagate when the lambda takes exactly one argument per list element (the shape this
            // mapping assumes). Some callables pair a list child0 with a lambda of a different arity -- e.g.
            // HybridRank, whose child0 is the positional scoring tuple but whose Fuse lambda takes a single
            // rank-vector argument -- and indexing Arg(j) past the lambda's args would be out of range.
            if (lambda.Args().Size() != callableInput->ChildrenSize()) {
                continue;
            }
            for(size_t j=0; j<callableInput->ChildrenSize(); j++){
                auto inputStats = kqpStats->GetStats(callableInput->Child(j) );
                if (inputStats){
                    kqpStats->SetStats( lambda.Args().Arg(j).Raw(), inputStats );
                }
            }

        }
        else {
            auto inputStats = kqpStats->GetStats(callableInput.Get());
            if (!inputStats) {
                return;
            }

            // We have a special case of Olap tables, where statistics is computed before lambda, but
            // is finalized after visiting labda (which may contain a filter)
            if (kqpStats->GetStats(input.Get())){
                inputStats = kqpStats->GetStats(input.Get());
            }

            kqpStats->SetStats( lambda.Args().Arg(0).Raw(), inputStats );
        }
    }
}

/**
 * After processing the lambda for the stage we set the stage output to the result of the lambda
*/
void InferStatisticsForStage(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto stage = inputNode.Cast<TDqStageBase>();

    auto lambdaStats = kqpStats->GetStats( stage.Program().Body().Raw());
    if (lambdaStats){
        kqpStats->SetStats( stage.Raw(), lambdaStats );
    }
}

void InferStatisticsForDqMerge(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto merge = inputNode.Cast<TDqCnMerge>();

    auto inputStats = kqpStats->GetStats(merge.Output().Raw());
    if (!inputStats) {
        return;
    }

    auto newStats = std::make_shared<TOptimizerStatistics>(*inputStats);

    TVector<TJoinColumn> sorting;
    sorting.reserve(merge.SortColumns().Size());
    for (const auto& c : merge.SortColumns()) {
        auto column = c.Column().StringValue();
        auto sortDir = c.SortDirection().StringValue();

        if (sortDir != "Asc") {
            sorting.clear();
            break;
        }

        auto alias = ExtractAlias(column);
        auto columnNoAlias = RemoveAliases(column);
        sorting.emplace_back(std::move(alias), std::move(columnNoAlias));
    }

    YQL_CLOG(TRACE, CoreDq) << "DqCnMerge input stats: " << inputStats->ToString();
    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for Merge: " << newStats->ToString();

    kqpStats->SetStats(merge.Raw(), newStats);
}

void InferStatisticsForUnionAll(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto unionAll = inputNode.Cast<TCoUnionAll>();

    auto stats = std::make_shared<TOptimizerStatistics>();
    for (const auto& input: input->Children()) {
        if (auto inputStats = kqpStats->GetStats(input.Get())) {
            stats->Nrows += inputStats->Nrows;
            stats->ByteSize += inputStats->ByteSize;
            stats->Cost += inputStats->Cost;
        }
    }

    kqpStats->SetStats(inputNode.Raw(), std::move(stats));
}

/**
 * Just update the sorted order with alias
 */
void InferStatisticsForDqPhyCrossJoin(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto cross = inputNode.Cast<TDqPhyCrossJoin>();

    auto inputStats = kqpStats->GetStats(cross.LeftInput().Raw());
    if (!inputStats) {
        return;
    }

    auto outputStats = RemoveSorting(inputStats);
    kqpStats->SetStats(cross.Raw(), outputStats);
}

void InferStatisticsForAsStruct(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto asStruct = inputNode.Cast<TCoAsStruct>();

    TTableAliasMap aliases;
    std::shared_ptr<TOptimizerStatistics> inputStats;
    TString structString;
    for (const auto& field: input->Children()) {
        if (field->ChildrenSize() != 2) {
            continue;
        }

        auto maybeAtom = field->Child(0);
        if (!maybeAtom->IsAtom()) {
            continue;
        }

        auto renameTo = TString(maybeAtom->Content());
        structString.append(renameTo).append(";");
        if (renameTo.empty()) {
            continue;
        }

        auto maybeMember = field->Child(1);
        if (!TCoMember::Match(maybeMember)) {
            continue;
        }
        auto member = TExprBase(maybeMember).Cast<TCoMember>();

        auto renameFrom = member.Name().StringValue();
        if (renameFrom.empty()) {
            continue;
        }

        auto memberStats = kqpStats->GetStats(member.Struct().Raw());
        if (inputStats == nullptr) {
            inputStats = memberStats;
        }

        if (memberStats && memberStats->TableAliases) {
            aliases.Merge(*memberStats->TableAliases);
        }

        aliases.AddRename(renameFrom, renameTo);
    }

    std::shared_ptr<TOptimizerStatistics> stats;
    if (inputStats == nullptr) {
        stats = std::make_shared<TOptimizerStatistics>();
    } else {
        stats = std::make_shared<TOptimizerStatistics>(*inputStats);
    }

    stats->TableAliases = MakeIntrusive<TTableAliasMap>(std::move(aliases));
    YQL_CLOG(TRACE, CoreDq) << "Propogate TableAliases for Struct[" << structString << "]: " << stats->TableAliases->ToString();
    kqpStats->SetStats(inputNode.Raw(), std::move(stats));
}

void InferStatisticsForTopBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto topBase = inputNode.Cast<TCoTopBase>();

    auto inputStats = kqpStats->GetStats(topBase.Input().Raw());
    if (!inputStats) {
        return;
    }

    auto topStats = std::make_shared<TOptimizerStatistics>(*inputStats);
    TSimpleSharedPtr<TOrderingsStateMachine> sortingsFSM = kqpStats ? kqpStats->SortingsFSM : nullptr;
    auto orderingInfo = GetTopBaseSortingOrderingInfo(topBase, sortingsFSM, topStats->TableAliases.Get());
    if (
        sortingsFSM &&
        !topStats->SortingOrderings.ContainsSorting(orderingInfo.OrderingIdx) &&
        inputNode.Maybe<TCoTopSort>() // TopBase can be Top, which doesn't sort the input
    ) {
        topStats->SortingOrderings = sortingsFSM->CreateState(orderingInfo.OrderingIdx);
    }
    topStats->SortingOrderingIdx = orderingInfo.OrderingIdx;

    TString propagatedAliases;
    if (topStats->TableAliases) {
        propagatedAliases = topStats->TableAliases ? topStats->TableAliases->ToString() : "empty";
    }
    YQL_CLOG(TRACE, CoreDq) << "Input of the TopBase: " << inputStats->ToString();
    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for TopBase: " << topStats->ToString() << ", propagated aliases: " << propagatedAliases;
    kqpStats->SetStats(inputNode.Raw(), std::move(topStats));
}

void InferStatisticsForSortBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto sortBase = inputNode.Cast<TCoSortBase>();

    auto inputStats = kqpStats->GetStats(sortBase.Input().Raw());
    if (!inputStats) {
        return;
    }
    auto topStats = std::make_shared<TOptimizerStatistics>(*inputStats);
    TSimpleSharedPtr<TOrderingsStateMachine> sortingsFSM = kqpStats ? kqpStats->SortingsFSM : nullptr;
    auto orderingInfo = GetSortBaseSortingOrderingInfo(sortBase, sortingsFSM, topStats->TableAliases.Get());
    if (sortingsFSM && !topStats->SortingOrderings.ContainsSorting(orderingInfo.OrderingIdx)) {
        topStats->SortingOrderings = sortingsFSM->CreateState(orderingInfo.OrderingIdx);
    }
    topStats->SortingOrderingIdx = orderingInfo.OrderingIdx;

    TString propagatedAliases;
    if (topStats->TableAliases) {
        propagatedAliases = topStats->TableAliases ? topStats->TableAliases->ToString() : "empty";
    }
    YQL_CLOG(TRACE, CoreDq) << "Input of the SortBase: " << inputStats->ToString();
    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for SortBase: " << topStats->ToString() << ", propagated aliases: " << propagatedAliases;
    kqpStats->SetStats(inputNode.Raw(), std::move(topStats));
}

template <typename TAggregationCallable>
void InferStatisticsForAggregationCallable(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto inputNode = TExprBase(input);
    auto aggr = inputNode.Cast<TAggregationCallable>();

    auto inputStats = kqpStats->GetStats(aggr.Input().Raw());
    if (!inputStats) {
        return;
    }

    TOptimizerStatistics aggStats = *inputStats;

    TSimpleSharedPtr<TOrderingsStateMachine> shufflingsFSM = kqpStats ? kqpStats->ShufflingsFSM : nullptr;
    if (shufflingsFSM) {
        auto shuffling = TShuffling(GetKeySelectorOrdering(aggr.KeySelectorLambda()));
        std::int64_t orderingIdx = shufflingsFSM->FDStorage.FindShuffling(shuffling, inputStats->TableAliases.Get());
        if (!inputStats->LogicalOrderings.ContainsShuffle(orderingIdx)) {
            aggStats.LogicalOrderings = shufflingsFSM->CreateState(orderingIdx);
        }
        aggStats.ShufflingOrderingIdx = orderingIdx;
    }

    YQL_CLOG(TRACE, CoreDq) << "Infer statistics for " << input->Content() << " with stats: " << aggStats.ToString();
    kqpStats->SetStats(aggr.Raw(), std::make_shared<TOptimizerStatistics>(std::move(aggStats)));
}

template void InferStatisticsForAggregationCallable<TCoShuffleByKeys>(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);

void InferStatisticsForEquiJoin(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats) {
    auto equiJoin = TExprBase(input).Cast<TCoEquiJoin>();

    TTableAliasMap tableAliases;
    for (size_t i = 0; i < equiJoin.ArgCount() - 2; ++i) {
        auto input = equiJoin.Arg(i).Cast<TCoEquiJoinInput>();

        auto scope = input.Scope();
        if (!scope.Maybe<TCoAtom>()){
            continue;
        }

        TString label = scope.Cast<TCoAtom>().StringValue();
        auto joinArg = input.List();
        auto inputStats = kqpStats->GetStats(joinArg.Raw());
        if (inputStats == nullptr) {
            continue;
        }

        if (inputStats->Aliases) {
            inputStats->Aliases->insert(std::move(label));
        } else
        if (inputStats->TableAliases) {
            tableAliases.Merge(*inputStats->TableAliases);
        }
    }

    auto joinSettings = equiJoin.Arg(equiJoin.ArgCount() - 1);
    for (const auto& option : joinSettings.Ref().Children()) {
        if (option->Head().IsAtom("rename")) {
            TCoAtom fromName{option->Child(1)};
            YQL_ENSURE(!fromName.Value().empty());
            TCoAtom toName{option->Child(2)};
            if (!toName.Value().empty()) {
                tableAliases.AddRename(fromName.StringValue(), toName.StringValue());
            }
        }
    }

    if (tableAliases.Empty()) {
        return;
    }

    YQL_CLOG(TRACE, CoreDq) << "Propogate TableAliases for EquiJoin: " << tableAliases.ToString();

    if (auto equiJoinStats = kqpStats->GetStats(equiJoin.Raw())) {
        equiJoinStats->TableAliases = MakeIntrusive<TTableAliasMap>(std::move(tableAliases));
    } else {
        equiJoinStats = std::make_shared<TOptimizerStatistics>();
        equiJoinStats->TableAliases = MakeIntrusive<TTableAliasMap>(std::move(tableAliases));
        kqpStats->SetStats(equiJoin.Raw(), std::move(equiJoinStats));
    }
}


std::shared_ptr<TOptimizerStatistics> RemoveSorting(const std::shared_ptr<TOptimizerStatistics>& stats) {
    if (stats->SortingOrderings.HasState()) {
        auto newStats = *stats;
        newStats.SortingOrderings.RemoveState();
        return std::make_shared<TOptimizerStatistics>(std::move(newStats));
    } else {
        return stats;
    }
}

std::shared_ptr<TOptimizerStatistics> RemoveSorting(const std::shared_ptr<TOptimizerStatistics>& stats, const TExprNode::TPtr& input) {
    if (
        TDqCnHashShuffle::Match(input.Get()) ||
        TDqCnBroadcast::Match(input.Get()) ||
        TDqCnUnionAll::Match(input.Get())
    ) {
        return RemoveSorting(stats);
    } else {
        return stats;
    }
}

std::shared_ptr<TOptimizerStatistics> RemoveShuffling(const std::shared_ptr<TOptimizerStatistics>& stats) {
    if (stats->LogicalOrderings.HasState()) {
        auto newStats = *stats;
        newStats.LogicalOrderings.RemoveState();
        return std::make_shared<TOptimizerStatistics>(std::move(newStats));
    } else {
        return stats;
    }
}

std::shared_ptr<TOptimizerStatistics> RemoveShuffling(const std::shared_ptr<TOptimizerStatistics>& stats, const TExprNode::TPtr& input) {
    if (
        TDqCnMerge::Match(input.Get()) ||
        TDqCnBroadcast::Match(input.Get()) ||
        TDqCnUnionAll::Match(input.Get())
    ) {
        return RemoveShuffling(stats);
    } else {
        return stats;
    }
}

std::shared_ptr<TOptimizerStatistics> RemoveOrderings(const std::shared_ptr<TOptimizerStatistics>& stats, const TExprNode::TPtr& input) {
    return RemoveSorting(RemoveShuffling(stats, input), input);
}

bool NeedCalc(TExprBase node) {
    auto type = node.Ref().GetTypeAnn();
    if (type->IsSingleton()) {
        return false;
    }
    if (type->GetKind() == NYql::ETypeAnnotationKind::Optional) {
        if (node.Maybe<TCoNothing>()) {
            return false;
        }
        if (auto maybeJust = node.Maybe<TCoJust>()) {
            return NeedCalc(maybeJust.Cast().Input());
        }
        return true;
    }
    if (type->GetKind() == NYql::ETypeAnnotationKind::Tuple) {
        if (auto maybeTuple = node.Maybe<TExprList>()) {
            return AnyOf(maybeTuple.Cast(), [](const auto& item) { return NeedCalc(item); });
        }
        return true;
    }
    if (type->GetKind() == NYql::ETypeAnnotationKind::List) {
        if (node.Maybe<TCoList>()) {
            YQL_ENSURE(node.Ref().ChildrenSize() == 1, "Should be rewritten to AsList");
            return false;
        }
        if (auto maybeAsList = node.Maybe<TCoAsList>()) {
            return AnyOf(maybeAsList.Cast().Args(), [](const auto& item) { return NeedCalc(TExprBase(item)); });
        }
        return true;
    }
    YQL_ENSURE(type->GetKind() == NYql::ETypeAnnotationKind::Data,
                "Object of type " << *type << " should not be considered for calculation");
    return !node.Maybe<TCoDataCtor>();
}

bool IsLiteralDataExpr(TExprBase node) {
    auto type = node.Ref().GetTypeAnn();
    if (type->IsSingleton()) {
        return false;
    }
    if (node.Maybe<TCoDataCtor>()) {
        return true;
    }
    if (node.Maybe<TCoNothing>()) {
        return true;
    }
    if (auto maybeJust = node.Maybe<TCoJust>()) {
        return IsLiteralDataExpr(maybeJust.Cast().Input());
    }
    if (node.Maybe<TCoPgConst>()) {
        return true;
    }
    return false;
}

/***
 * Check if the expression is a constant expression
 * Its type annotation need to specify that its a data type, and then we check:
 *   - If its a literal, its a constant expression
 *   - If its a callable in the while list and all children are constant expressions, then its a constant expression
 *   - If one of the child is a type expression, it also passes the check
 */
bool IsConstantExpr(const TExprNode::TPtr& input, bool foldUdfs) {
    return IsConstantExpr(input, foldUdfs, {});
}

bool IsConstantExpr(const TExprNode::TPtr& input, bool foldUdfs, const TUdfFoldingCheck& canFoldUdfs) {
    if (!input->GetTypeAnn()) {
        return false;
    }
    if (input->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Pg) {
        return IsConstantExprPg(input);
    }
    if (foldUdfs && (input->IsCallable("Map") || input->IsCallable("FlatMap"))) {
        return IsSuitableToFoldFlatMap(input, canFoldUdfs);
    }
    if (foldUdfs && (input->IsCallable("Apply"))) {
        return IsConstantUdf(input, canFoldUdfs);
    }
    if (!NYql::IsDataOrOptionalOfData(input->GetTypeAnn())) {
        return false;
    }
    if (!NeedCalc(TExprBase(input))) {
        return true;
    } else if (input->IsCallable(ConstantFoldingWhiteList)) {
        for (size_t i = 0; i < input->ChildrenSize(); i++) {
            auto callableInput = input->Child(i);
            if (callableInput->GetTypeAnn()->GetKind() != NYql::ETypeAnnotationKind::Type && !IsConstantExpr(callableInput, foldUdfs, canFoldUdfs)) {
                return false;
            }
        }
        return true;
    }
    return false;
}

bool IsConstantExprWithParams(const TExprNode::TPtr& input, const TUdfFoldingCheck& canFoldUdfs) {
    if (input->IsCallable("Parameter")) {
        return true;
    }
    if (!input->GetTypeAnn()) {
        return false;
    }
    if (input->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Pg) {
        return IsConstantExprPg(input);
    }
    if (!NYql::IsDataOrOptionalOfData(input->GetTypeAnn())) {
        return false;
    }
    if (!NeedCalc(TExprBase(input))) {
        return true;
    } else if (input->IsCallable(ConstantFoldingWhiteList)) {
        for (size_t i = 0; i < input->ChildrenSize(); i++) {
            auto callableInput = input->Child(i);
            if (callableInput->GetTypeAnn()->GetKind() != NYql::ETypeAnnotationKind::Type && !IsConstantExprWithParams(callableInput, canFoldUdfs)) {
                return false;
            }
        }
        return true;
    } else if (TCoApply::Match(input.Get()) && IsConstantUdf(input, canFoldUdfs)) {
        return true;
    }
    return false;
}

TVector<TJoinColumn> GetKeySelectorOrdering(const TCoLambda& keySelector) {
    TVector<TJoinColumn> ordering;
    if (auto body = keySelector.Body().template Maybe<TCoMember>()) {
        ordering.push_back(TJoinColumn::FromString(body.Cast().Name().StringValue()));
    } else if (auto body = keySelector.Body().template Maybe<TExprList>()) {
        for (size_t i = 0; i < body.Cast().Size(); ++i) {
            auto item = body.Cast().Item(i);
            auto collectMember = [&ordering](auto&& self, const TExprBase& item) -> void {
                if (auto member = item.Maybe<TCoMember>()) {
                    ordering.push_back(TJoinColumn::FromString(member.Cast().Name().StringValue()));
                }
                if (auto coalesce = item.Maybe<TCoCoalesce>()) {
                    self(self, TExprBase(coalesce.Cast().Predicate()));
                }
            };
            collectMember(collectMember, item);
        }
    }
    return ordering;
}

TOrderingInfo GetAggregationBaseShuffleOrderingInfo(
    const TCoAggregateBase& aggregationBase,
    const TSimpleSharedPtr<TOrderingsStateMachine>& shufflingsFSM,
    TTableAliasMap* tableAlias
) {
    TVector<TJoinColumn> ordering;
    ordering.reserve(aggregationBase.Keys().Size());
    for (const auto& key: aggregationBase.Keys()) {
        TString aggregationKey = key.StringValue();
        ordering.emplace_back(TJoinColumn::FromString(aggregationKey));
    }

    std::int64_t orderingIdx = -1;
    if (shufflingsFSM) {
        auto shuffling = TShuffling(ordering);
        orderingIdx = shufflingsFSM->FDStorage.FindShuffling(shuffling, tableAlias);
    }

    return TOrderingInfo{
        .OrderingIdx = orderingIdx,
        .Ordering = std::move(ordering)
    };
}

template <typename TSortCallable>
TOrderingInfo GetSortingOrderingInfoImpl(
    const TSortCallable& sortCallable,
    const TSimpleSharedPtr<TOrderingsStateMachine>& sortingsFSM,
    TTableAliasMap* tableAlias
) {
    const auto& keySelector = sortCallable.KeySelectorLambda();
    TVector<TJoinColumn> sorting = GetKeySelectorOrdering(keySelector);

    auto getDirection = [] (TExprBase expr) {
        if (!expr.Maybe<TCoBool>()) {
            return TOrdering::TItem::EDirection::ENone;
        }
        if (!FromString<bool>(expr.Cast<TCoBool>().Literal().Value())) {
            return TOrdering::TItem::EDirection::EDescending;
        }
        return TOrdering::TItem::EDirection::EAscending;
    };

    std::vector<TOrdering::TItem::EDirection> directions;
    const auto& sortDirections = sortCallable.SortDirections();
    if (auto maybeList = sortDirections.template Maybe<TExprList>()) {
        for (const auto& expr : maybeList.Cast()) {
            directions.push_back(getDirection(expr));
        }
    } else if (auto maybeBool = sortDirections.template Maybe<TCoBool>()) {
        directions.push_back(getDirection(TExprBase(maybeBool.Cast())));
    }

    if (directions.empty()) {
        return TOrderingInfo();
    }

    std::int64_t orderingIdx = -1;
    if (sortingsFSM) {
        orderingIdx = sortingsFSM->FDStorage.FindSorting(TSorting(sorting, directions), tableAlias);
    }

    return TOrderingInfo{
        .OrderingIdx = orderingIdx,
        .Directions = std::move(directions),
        .Ordering = std::move(sorting)
    };
}

TOrderingInfo GetSortBaseSortingOrderingInfo(
    const TCoSortBase& sort,
    const TSimpleSharedPtr<TOrderingsStateMachine>& sortingsFSM,
    TTableAliasMap* tableAlias
) {
    return GetSortingOrderingInfoImpl(sort, sortingsFSM, tableAlias);
}

TOrderingInfo GetTopBaseSortingOrderingInfo(
    const TCoTopBase& topBase,
    const TSimpleSharedPtr<TOrderingsStateMachine>& sortingsFSM,
    TTableAliasMap* tableAlias
) {
    return GetSortingOrderingInfoImpl(topBase, sortingsFSM, tableAlias);
}

} // namespace NKikimr::NKqp
