#include "kqp_opt_log_json_index.h"
#include "kqp_opt_log_impl.h"

#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/fulltext_regex.h>
#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/common/kqp_expr_helpers.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/library/yql/dq/opt/dq_opt_phy.h>

#include <yql/essentials/core/extract_predicate/extract_predicate.h>
#include <yql/essentials/core/yql_expr_constraint.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/hash.h>
#include <util/generic/algorithm.h>

#include <span>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NDq;
using namespace NYql::NNodes;

namespace {

TCoAtomList BuildKeyColumnsList(TPositionHandle pos, TExprContext& ctx, const auto& columnsToSelect) {
    TVector<TExprBase> columnsList;
    columnsList.reserve(columnsToSelect.size());
    for (auto column : columnsToSelect) {
        auto atom = Build<TCoAtom>(ctx, pos)
            .Value(column)
            .Done();

        columnsList.emplace_back(std::move(atom));
    }

    return Build<TCoAtomList>(ctx, pos)
        .Add(columnsList)
        .Done();
}

TCoAtomList BuildKeyColumnsList(const TKikimrTableDescription& table, TPositionHandle pos, TExprContext& ctx) {
    return BuildKeyColumnsList(pos, ctx, table.Metadata->KeyColumnNames);
}

// Prefix-table read columns: the index prefix key columns with the trailing
// embedding column replaced by __ydb_id.
TCoAtomList BuildPrefixColumnsList(const TIndexDescription& indexDesc, TPositionHandle pos, TExprContext& ctx) {
    auto columns = indexDesc.KeyColumns;
    columns.back().assign(NTableIndex::NKMeans::IdColumn);
    return BuildKeyColumnsList(pos, ctx, columns);
}

TCoAtomList MergeColumns(const NNodes::TCoAtomList& col1, const TVector<TString>& col2, TExprContext& ctx) {
    TMap<TString, TCoAtom> columns;
    for (const auto& c : col1) {
        YQL_ENSURE(columns.insert({c.StringValue(), c}).second);
    }

    for (const auto& c : col2) {
        if (!columns.contains(c)) {
            auto atom = Build<TCoAtom>(ctx, col1.Pos())
                .Value(c)
                .Done();
            columns.insert({c, std::move(atom)});
        }
    }

    TVector<TCoAtom> columnsList;
    columnsList.reserve(columns.size());
    for (auto [_, column] : columns) {
        columnsList.emplace_back(std::move(column));
    }

    return Build<TCoAtomList>(ctx, col1.Pos())
        .Add(columnsList)
        .Done();
}

bool IsKeySelectorPkPrefix(NNodes::TCoLambda keySelector, const TKikimrTableDescription& tableDesc) {
    auto checkKey = [keySelector, &tableDesc] (const TExprBase& key, ui32 index) {
        if (!key.Maybe<TCoMember>()) {
            return false;
        }

        auto member = key.Cast<TCoMember>();
        if (member.Struct().Raw() != keySelector.Args().Arg(0).Raw()) {
            return false;
        }

        auto column = member.Name().StringValue();
        auto columnIndex = tableDesc.GetKeyColumnIndex(column);
        if (!columnIndex || *columnIndex != index) {
            return false;
        }

        return true;
    };

    auto lambdaBody = keySelector.Body();
    if (auto maybeTuple = lambdaBody.Maybe<TExprList>()) {
        auto tuple = maybeTuple.Cast();
        for (size_t i = 0; i < tuple.Size(); ++i) {
            if (!checkKey(tuple.Item(i), i)) {
                return false;
            }
        }
    } else {
        if (!checkKey(lambdaBody, 0)) {
            return false;
        }
    }

    return true;
}

bool IsTableExistsKeySelector(NNodes::TCoLambda keySelector, const TKikimrTableDescription& tableDesc, TVector<TString>* columns) {
    auto checkKey = [keySelector, &tableDesc, columns] (const TExprBase& key) {
        if (!key.Maybe<TCoMember>()) {
            return false;
        }

        auto member = key.Cast<TCoMember>();
        if (member.Struct().Raw() != keySelector.Args().Arg(0).Raw()) {
            return false;
        }

        auto column = member.Name().StringValue();
        if (!tableDesc.Metadata->Columns.contains(column)) {
            return false;
        }

        if (columns) {
            columns->emplace_back(std::move(column));
        }

        return true;
    };

    auto lambdaBody = keySelector.Body();
    if (auto maybeTuple = lambdaBody.Maybe<TExprList>()) {
        auto tuple = maybeTuple.Cast();
        for (size_t i = 0; i < tuple.Size(); ++i) {
            if (!checkKey(tuple.Item(i))) {
                return false;
            }
        }
    } else {
        if (!checkKey(lambdaBody)) {
            return false;
        }
    }

    return true;
}

bool CanPushTopSort(const TCoTopBase& node, const TKikimrTableDescription& indexDesc, TVector<TString>* columns) {
    return IsTableExistsKeySelector(node.KeySelectorLambda(), indexDesc, columns);
}

bool IsVectorIndexMetricCompatible(const TIndexDescription& indexDesc, TStringBuf methodName, bool ascending, TString* expectedUsage = nullptr) {
    YQL_ENSURE(TIndexDescription::IsVectorIndex(indexDesc.Type), "Unsupported index type");

    const auto& col = indexDesc.KeyColumns.back();
    const auto& desc = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(indexDesc.SpecializedIndexDescription);

    auto mismatch = [&](TString message) {
        if (expectedUsage) {
            *expectedUsage = std::move(message);
        }
        return false;
    };

    switch (desc.settings().settings().metric()) {
        case Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT:
            if (!ascending && methodName == "Knn.InnerProductSimilarity") {
                return true;
            }
            return mismatch(TStringBuilder() << "Knn::InnerProductSimilarity(" << col << ", ...) DESC");
        case Ydb::Table::VectorIndexSettings::SIMILARITY_COSINE:
        case Ydb::Table::VectorIndexSettings::DISTANCE_COSINE:
            if ((ascending && methodName == "Knn.CosineDistance")
                || (!ascending && methodName == "Knn.CosineSimilarity"))
            {
                return true;
            }
            return mismatch(TStringBuilder() << "Knn::CosineSimilarity(" << col
                << ", ...) DESC or Knn::CosineDistance(" << col << ", ...) ASC");
        case Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN:
            if (ascending && methodName == "Knn.ManhattanDistance") {
                return true;
            }
            return mismatch(TStringBuilder() << "Knn::ManhattanDistance(" << col << ", ...) ASC");
        case Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN:
            if (ascending && methodName == "Knn.EuclideanDistance") {
                return true;
            }
            return mismatch(TStringBuilder() << "Knn::EuclideanDistance(" << col << ", ...) ASC");
        case Ydb::Table::VectorIndexSettings::METRIC_UNSPECIFIED:
        case Ydb::Table::VectorIndexSettings_Metric_VectorIndexSettings_Metric_INT_MIN_SENTINEL_DO_NOT_USE_:
        case Ydb::Table::VectorIndexSettings_Metric_VectorIndexSettings_Metric_INT_MAX_SENTINEL_DO_NOT_USE_:
            break;
    }

    return mismatch("a valid vector metric in the index definition");
}

struct THnswDistanceOperands {
    TMaybeNode<TCoApply> Apply;
    TVector<TCoFlatMap> Maps;
    ui32 EmbeddingArg = 0;
    const TExprNode* EmbeddingBinding = nullptr;
    bool HasNullableGuard = false;
};

THnswDistanceOperands MatchHnswDistanceOperands(const TExprBase& body, const TCoArguments& args, TStringBuf column) {
    THnswDistanceOperands match;
    auto expr = body;
    while (const auto map = expr.Maybe<TCoFlatMap>()) {
        match.Maps.push_back(map.Cast());
        expr = map.Cast().Lambda().Body();
    }
    const auto apply = expr.Maybe<TCoApply>();
    if (!apply || apply.Cast().Args().Count() != 3) {
        return {};
    }

    for (ui32 arg = 1; arg < 3; ++arg) {
        auto operand = TExprBase(apply.Cast().Ref().ChildPtr(arg));
        const TExprNode* binding = nullptr;
        for (auto it = match.Maps.rbegin(); it != match.Maps.rend(); ++it) {
            if (operand.Raw() == it->Lambda().Args().Arg(0).Raw()) {
                binding = operand.Raw();
                operand = it->Input();
            }
        }
        const auto member = operand.Maybe<TCoMember>();
        if (member && member.Cast().Name().Value() == column && member.Cast().Struct().Raw() == args.Arg(0).Raw()) {
            match.Apply = apply;
            match.EmbeddingArg = arg;
            match.EmbeddingBinding = binding;
            auto target = apply.Cast().Ref().ChildPtr(3 - arg);
            for (auto it = match.Maps.rbegin(); it != match.Maps.rend(); ++it) {
                const auto* mapArg = it->Lambda().Args().Arg(0).Raw();
                if (mapArg == binding) {
                    continue;
                }
                if (FindNode(target, [&](const TExprNode::TPtr& node) { return node.Get() == mapArg; })) {
                    target = it->Input().Ptr();
                } else {
                    match.HasNullableGuard = true;
                }
            }
            return match;
        }
    }
    return {};
}

bool CanUseVectorIndex(const TIndexDescription& indexDesc, const TCoArguments& lambdaArgs,
    const TExprBase& lambdaBody, const TCoTopBase& top, TString& error) {
    Y_ASSERT(TIndexDescription::IsVectorIndex(indexDesc.Type));
    // TODO(mbkkt) We need to account top.Count(), but not clear what to if it's value is runtime?
    const auto& col = indexDesc.KeyColumns.back();
    auto checkMember = [&] (const TExprBase& expr) {
        auto member = expr.Maybe<TCoMember>();
        return member && member.Cast().Name().Value() == col;
    };
    auto checkUdf = [&] (const TExprBase& expr, bool checkMembers) {
        auto apply = expr.Maybe<TCoApply>();
        if (!apply || apply.Cast().Args().Count() != 3) {
            return false;
        }
        if (checkMembers) {
            auto args = apply.Cast().Args();
            if (absl::c_none_of(args, [&] (const TExprBase& expr) { return checkMember(expr); })) {
                return false;
            }
        }
        auto udf = apply.Cast().Callable().Maybe<TCoUdf>();
        if (!udf) {
            return false;
        }
        auto directions = top.SortDirections().Maybe<TCoBool>();
        if (!directions) {
            return false;
        }
        const bool asc = directions.Cast().Literal().Value() == "true";
        const auto methodName = udf.Cast().MethodName().Value();
        return IsVectorIndexMetricCompatible(indexDesc, methodName, asc, &error);
    };
    if (indexDesc.Type == TIndexDescription::EType::GlobalSyncHnsw) {
        const auto match = MatchHnswDistanceOperands(lambdaBody, lambdaArgs, col);
        return match.Apply && checkUdf(match.Apply.Cast(), false);
    }

    // lambdaBody may be:
    // 1) Knn::Distance(Member(input row, 'embedding'), expression) where input row = freearg0.
    // 2) FlatMap(<freearg0>, lambda freearg0: Knn::Distance(Member(freearg0, 'embedding'), <expression>))
    // 3) FlatMap(<expression>, lambda expr: FlatMap(<freearg0>, lambda freearg0: Knn::Distance(Member(freearg0, 'embedding'), expr)))
    // In the latter case we should also check the inner lambda.
    if (lambdaBody.Maybe<TCoFlatMap>()) {
        auto flatMap = lambdaBody.Cast<TCoFlatMap>();
        auto flatMapInput = flatMap.Input();
        auto member = flatMapInput.Maybe<TCoMember>();
        if (member && member.Cast().Struct().Maybe<TCoArgument>()) {
            return member.Cast().Name().Value() == col && checkUdf(flatMap.Lambda().Body(), false);
        }
        auto inner = flatMap.Lambda().Body();

        if (inner.Maybe<TCoFlatMap>()) {
            auto innerMap = inner.Cast<TCoFlatMap>();
            auto innerMapInput = innerMap.Input();
            auto member = innerMapInput.Maybe<TCoMember>();
            if (member && member.Cast().Struct().Maybe<TCoArgument>()) {
                if (member.Cast().Name().Value() == col) {
                    // Second case
                    return checkUdf(innerMap.Lambda().Body(), false);
                } else {
                    // Other column
                    return false;
                }
            }
        }
    }
    return checkUdf(lambdaBody, true);
}

struct TReadMatch {
    TMaybeNode<TKqlReadTableIndex> Read;
    TMaybeNode<TKqlReadTableIndexRanges> ReadRanges;


    static TReadMatch Match(TExprBase expr, const TKqpOptimizeContext&) {
        if (auto read = expr.Maybe<TKqlReadTableIndex>()) {
            return {read.Cast(), {}};
        }

        if (auto read = expr.Maybe<TKqlReadTableIndexRanges>()) {
            return {{}, read.Cast()};
        }

        return {};
    }

    static TReadMatch MatchIndexedRead(TExprBase expr, const TKqpOptimizeContext& kqpCtx) {
        if (auto read = expr.Maybe<TKqlReadTableIndex>()) {

            const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Cast().Table().Path());
            YQL_ENSURE(tableDesc.Metadata);
            auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(read.Cast().Index().Value());
            if (indexDesc->Type == TIndexDescription::EType::GlobalFulltextPlain
                || indexDesc->Type == TIndexDescription::EType::GlobalFulltextRelevance
                || indexDesc->Type == TIndexDescription::EType::GlobalJson
                || indexDesc->Type == TIndexDescription::EType::GlobalFulltextCompact
                || indexDesc->Type == TIndexDescription::EType::GlobalFulltextCompactRelevance
                || indexDesc->Type == TIndexDescription::EType::GlobalJsonCompact) {
                return {};
            }

            if (TIndexDescription::IsVectorIndex(indexDesc->Type)) {
                return {};
            }

            return {read.Cast(), {}};
        }
        if (auto read = expr.Maybe<TKqlReadTableIndexRanges>()) {

            const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Cast().Table().Path());
            YQL_ENSURE(tableDesc.Metadata);
            auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(read.Cast().Index().Value());
            if (indexDesc->Type == TIndexDescription::EType::GlobalFulltextPlain
                || indexDesc->Type == TIndexDescription::EType::GlobalFulltextRelevance
                || indexDesc->Type == TIndexDescription::EType::GlobalJson
                || indexDesc->Type == TIndexDescription::EType::GlobalFulltextCompact
                || indexDesc->Type == TIndexDescription::EType::GlobalFulltextCompactRelevance
                || indexDesc->Type == TIndexDescription::EType::GlobalJsonCompact) {
                return {};
            }

            if (TIndexDescription::IsVectorIndex(indexDesc->Type)) {
                return {};
            }

            return {{}, read.Cast()};
        }
        return {};
    }

    static TReadMatch MatchSyncVectorKMeansTreeRead(const TExprBase& node, const TKqpOptimizeContext& kqpCtx) {
        auto read = TReadMatch::Match(node, kqpCtx);
        if (!read || read.Index().Value().empty()) {
            return {};
        }

        const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
        YQL_ENSURE(tableDesc.Metadata);
        auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(read.Index().Value());
        if (!TIndexDescription::IsVectorIndex(indexDesc->Type)) {
            return {};
        }

        return read;
    }

    static TReadMatch MatchFullTextRead(const TExprBase& node, const TKqpOptimizeContext& kqpCtx) {
        auto read = TReadMatch::Match(node, kqpCtx);
        if (!read || read.Index().Value().empty()) {
            return {};
        }

        const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
        YQL_ENSURE(tableDesc.Metadata);
        auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(read.Index().Value());
        if (indexDesc->Type != TIndexDescription::EType::GlobalFulltextPlain
            && indexDesc->Type != TIndexDescription::EType::GlobalFulltextRelevance
            && indexDesc->Type != TIndexDescription::EType::GlobalFulltextCompact
            && indexDesc->Type != TIndexDescription::EType::GlobalFulltextCompactRelevance) {
            return {};
        }

        return read;
    }

    static TReadMatch MatchJsonRead(const TExprBase& node, const TKqpOptimizeContext& kqpCtx) {
        auto read = TReadMatch::Match(node, kqpCtx);
        if (!read || read.Index().Value().empty()) {
            return {};
        }

        const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
        YQL_ENSURE(tableDesc.Metadata);
        auto [_, indexDesc] = tableDesc.Metadata->GetIndex(read.Index().Value());
        if (indexDesc->Type != TIndexDescription::EType::GlobalJson &&
            indexDesc->Type != TIndexDescription::EType::GlobalJsonCompact) {
            return {};
        }

        return read;
    }

    operator bool () const {
        return Read.IsValid() || ReadRanges.IsValid();
    }

    TKqpTable Table() const {
        if (Read) {
            return Read.Cast().Table();
        }
        if (ReadRanges) {
            return ReadRanges.Cast().Table();
        }
        YQL_ENSURE(false, "Invalid ReadTableIndex match");
    }

    TCoAtom Index() const {
        if (Read) {
            return Read.Cast().Index();
        }
        if (ReadRanges) {
            return ReadRanges.Cast().Index();
        }
        YQL_ENSURE(false, "Invalid ReadTableIndex match");
    }

    TCoAtomList Columns() const {
        if (Read) {
            return Read.Cast().Columns();
        }
        if (ReadRanges) {
            return ReadRanges.Cast().Columns();
        }
        YQL_ENSURE(false, "Invalid ReadTableIndex match");
    }

    NYql::TPositionHandle Pos() const {
        if (Read) {
            return Read.Cast().Pos();
        }
        if (ReadRanges) {
            return ReadRanges.Cast().Pos();
        }
        YQL_ENSURE(false, "Invalid ReadTableIndex match");
    }

    TCoNameValueTupleList Settings() const {
        if (Read) {
            return Read.Cast().Settings();
        }
        if (ReadRanges) {
            return ReadRanges.Cast().Settings();
        }
        YQL_ENSURE(false, "Invalid ReadTableIndex match");
    }

    bool FullScan() const {
        if (Read) {
            return Read.Cast().Range().From().ArgCount() == 0 && Read.Cast().Range().To().ArgCount() == 0;
        }
        if (ReadRanges) {
            return TCoVoid::Match(ReadRanges.Cast().Ranges().Raw());
        }
        return false;
    }

    TExprBase BuildRead(TExprContext& ctx, TKqpTable tableMeta, TCoAtomList columns,
        const TMaybeNode<TCoNameValueTupleList>& settings = {}) const
    {
        if (Read) {
            return Build<TKqlReadTable>(ctx, Pos())
                .Table(tableMeta)
                .Range(Read.Range().Cast())
                .Columns(columns)
                .Settings(settings ? settings.Cast() : Settings())
                .Done();
        }

        if (ReadRanges) {
            return Build<TKqlReadTableRanges>(ctx, Pos())
                .Table(tableMeta)
                .Ranges(ReadRanges.Ranges().Cast())
                .Columns(columns)
                .Settings(settings ? settings.Cast() : Settings())
                .ExplainPrompt(ReadRanges.ExplainPrompt().Cast())
                .Done();
        }

        YQL_ENSURE(false);
    }
};

bool CheckIndexCovering(const TCoAtomList& readColumns, const TIntrusivePtr<TKikimrTableMetadata>& indexMeta) {
    for (const auto& col : readColumns) {
        if (!indexMeta->Columns.contains(col.StringValue())) {
            return false;
        }
    }
    return true;
}

TExprBase DoRewriteIndexRead(const TReadMatch& read, TExprContext& ctx,
    const TKikimrTableDescription& tableDesc, TIntrusivePtr<TKikimrTableMetadata> indexMeta,
    const TVector<TString>& extraColumns, const std::function<TExprBase(const TExprBase&)>& middleFilter = {})
{
    const bool isCovered = CheckIndexCovering(read.Columns(), indexMeta);

    if (read.FullScan()) {
        const auto indexName = read.Index().StringValue();
        auto issue = TIssue(ctx.GetPosition(read.Pos()), "Given predicate is not suitable for used index: " + indexName);
        SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_WRONG_INDEX_USAGE, issue);
        ctx.AddWarning(issue);
    }

    if (isCovered) {
        // We can read all data from index table.
        auto ret = read.BuildRead(ctx, BuildTableMeta(*indexMeta, read.Pos(), ctx), read.Columns());

        if (middleFilter) {
            return middleFilter(ret);
        }
        return ret;
    }

    auto keyColumnsList = BuildKeyColumnsList(tableDesc, read.Pos(), ctx);
    auto columns = MergeColumns(keyColumnsList, extraColumns, ctx);

    TExprBase readIndexTable = read.BuildRead(ctx, BuildTableMeta(*indexMeta, read.Pos(), ctx), columns);

    if (middleFilter) {
        readIndexTable = middleFilter(readIndexTable);
    }

    if (extraColumns) {
        TCoArgument arg = Build<TCoArgument>(ctx, read.Pos())
            .Name("Arg")
            .Done();

        TVector<TExprBase> structMembers;
        structMembers.reserve(keyColumnsList.Size());

        for (const auto& keyColumn : keyColumnsList) {
            auto member = Build<TCoNameValueTuple>(ctx, read.Pos())
                .Name().Build(keyColumn.Value())
                .Value<TCoMember>()
                    .Struct(arg)
                    .Name().Build(keyColumn.Value())
                    .Build()
                .Done();

            structMembers.push_back(member);
        }

        // We need to save order for TopSort, otherwise TopSort will be replaced by Top during optimization (https://st.yandex-team.ru/YQL-15415)
        readIndexTable = Build<TCoMapBase>(ctx, read.Pos())
            .CallableName(readIndexTable.Maybe<TCoTopSort>() ? TCoOrderedMap::CallableName() : TCoMap::CallableName())
            .Input(readIndexTable)
            .Lambda()
                .Args({arg})
                .Body<TCoAsStruct>()
                    .Add(structMembers)
                    .Build()
                .Build()
            .Done();
    }

    TKqpStreamLookupSettings settings;
    settings.Strategy = EStreamLookupStrategyType::LookupRows;
    return Build<TKqlStreamLookupTable>(ctx, read.Pos())
        .Table(read.Table())
        .LookupKeys(readIndexTable.Ptr())
        .Columns(read.Columns())
        .Settings(settings.BuildNode(ctx, read.Pos()))
        .Done();
}

auto NewLambdaFrom(TExprContext& ctx, TPositionHandle pos, TNodeOnNodeOwnedMap& replaces, const TExprNode& args, const TExprBase& body) {
    const auto oldArgNodes = args.Children();
    replaces.clear();
    replaces.reserve(oldArgNodes.size());
    TExprNode::TListType newArgNodes;
    newArgNodes.reserve(oldArgNodes.size());
    for (const auto& arg : oldArgNodes) {
        auto newArg = ctx.ShallowCopy(*arg);
        YQL_ENSURE(replaces.emplace(arg.Get(), newArg).second);
        newArgNodes.emplace_back(std::move(newArg));
    }
    return TCoLambda{ctx.NewLambda(pos,
        ctx.NewArguments(pos, std::move(newArgNodes)),
        ctx.ReplaceNodes(TExprNode::TListType{body.Ptr()}, replaces))};
}

auto LevelLambdaFrom(
    const TIndexDescription& indexDesc, TExprContext& ctx, TPositionHandle pos, TNodeOnNodeOwnedMap& replaces,
    const TExprBase& fromArgs, const TExprBase& fromBody, TExprNode::TPtr& targetVectorExpr)
{
    if (indexDesc.Type == TIndexDescription::EType::GlobalSyncHnsw) {
        const auto match = MatchHnswDistanceOperands(fromBody, TCoArguments(fromArgs.Ptr()), indexDesc.KeyColumns.back());
        YQL_ENSURE(match.Apply);
        const auto apply = match.Apply.Cast();
        const auto target = TExprBase(apply.Ref().ChildPtr(3 - match.EmbeddingArg));
        auto targetExpr = target.Ptr();
        bool optionalTarget = target.Ref().GetTypeAnn()->IsOptionalOrNull();
        // Strip the tag on the vector value before rebuilding its optional
        // maps. Untag around an optional map aliases its MiniKQL IfPresent.
        if (const auto* type = RemoveOptionalType(target.Ref().GetTypeAnn());
            type->GetKind() == ETypeAnnotationKind::Tagged)
        {
            const auto tag = ctx.NewAtom(pos, type->Cast<TTaggedExprType>()->GetTag());
            if (optionalTarget) {
                const auto item = ctx.NewArgument(pos, "vector");
                targetExpr = ctx.NewCallable(pos, "Map", {targetExpr,
                    ctx.NewLambda(pos, ctx.NewArguments(pos, {item}), ctx.NewCallable(pos, "Untag", {item, tag}))});
            } else {
                targetExpr = ctx.NewCallable(pos, "Untag", {targetExpr, tag});
            }
        }
        const auto row = TCoArguments(fromArgs.Ptr()).Arg(0);
        const auto centroid = Build<TCoMember>(ctx, pos)
            .Struct(row)
            .Name().Build(NTableIndex::NKMeans::CentroidColumn)
            .Done();
        auto levelBody = ctx.ChangeChild(apply.Ref(), match.EmbeddingArg, centroid.Ptr());

        for (auto it = match.Maps.rbegin(); it != match.Maps.rend(); ++it) {
            const auto arg = it->Lambda().Args().Arg(0);
            if (FindNode(targetExpr, [&](const TExprNode::TPtr& node) { return node.Get() == arg.Raw(); })) {
                if (targetExpr.Get() == arg.Raw()) {
                    targetExpr = it->Input().Ptr();
                } else {
                    targetExpr = ctx.NewCallable(pos, optionalTarget ? "FlatMap" : "Map", {
                        it->Input().Ptr(), ctx.DeepCopyLambda(it->Lambda().Ref(), TExprNode::TPtr(targetExpr))});
                }
                optionalTarget = true;
            }
            if (arg.Raw() == match.EmbeddingBinding) {
                levelBody = ctx.ReplaceNode(std::move(levelBody), arg.Ref(), centroid.Ptr());
            } else {
                levelBody = ctx.ChangeChild(it->Ref(), TCoFlatMap::idx_Lambda,
                    ctx.DeepCopyLambda(it->Lambda().Ref(), std::move(levelBody)));
            }
        }
        targetVectorExpr = std::move(targetExpr);
        return NewLambdaFrom(ctx, pos, replaces, fromArgs.Ref(), TExprBase(levelBody)).Ptr();
    }

    auto newLambda = NewLambdaFrom(ctx, pos, replaces, *fromArgs.Raw(), fromBody);
    replaces.clear();
    auto args = newLambda.Args().Ptr();

    auto flatMap = newLambda.Body().Maybe<TCoFlatMap>();
    if (!flatMap) {
        auto apply = newLambda.Body().Cast<TCoApply>();
        for (auto arg : apply.Args()) {
            auto oldMember = arg.Maybe<TCoMember>();
            if (oldMember && oldMember.Cast().Name().Value() == indexDesc.KeyColumns.back()) {
                auto newMember = Build<TCoMember>(ctx, pos)
                    .Name().Build(NTableIndex::NKMeans::CentroidColumn)
                    .Struct(oldMember.Cast().Struct())
                .Done();
                replaces.emplace(oldMember.Raw(), newMember.Ptr());
            } else if (arg.Raw() != apply.Callable().Raw()) {
                targetVectorExpr = arg.Ptr();
            }
        }
        return ctx.NewLambda(pos,
            std::move(args),
            ctx.ReplaceNodes(TExprNode::TListType{apply.Ptr()}, replaces));
    }

    auto innerMap = flatMap.Cast().Lambda().Body().Maybe<TCoFlatMap>();
    if (innerMap) {
        // Handle the FlatMap(<expression>, lambda exprarg: FlatMap(<freearg0>, lambda freearg0: Knn::Distance(Member(freearg0, 'embedding'), exprarg))) case
        // See also CanUseVectorIndex()
        auto apply = innerMap.Cast().Lambda().Body().Cast<TCoApply>();
        TVector<TExprBase> newArgs;
        for (auto arg : apply.Args()) {
            if (arg.Raw() == apply.Callable().Raw()) {
                // Skip, callable is also returned in args for some reason
            } else if (arg.Raw() == innerMap.Cast().Lambda().Args().Arg(0).Raw()) {
                auto oldMember = innerMap.Cast().Input().Cast<TCoMember>();
                newArgs.push_back(Build<TCoMember>(ctx, pos)
                    .Name().Build(NTableIndex::NKMeans::CentroidColumn)
                    .Struct(oldMember.Struct())
                    .Done());
            } else {
                // Refer two levels up from this lambda... i.e. refer <expression> from <exprarg> in the line above
                if (arg.Raw() == flatMap.Cast().Lambda().Args().Arg(0).Raw()) {
                    targetVectorExpr = flatMap.Cast().Input().Ptr();
                } else {
                    targetVectorExpr = arg.Ptr();
                }
                newArgs.push_back(TExprBase(targetVectorExpr));
            }
        }
        auto newApply = Build<TCoApply>(ctx, pos)
            .Callable(apply.Callable())
            .FreeArgs()
                .Add(newArgs)
                .Build()
            .Done();
        replaces.emplace(innerMap.Raw(), newApply.Ptr());
        return ctx.NewLambda(pos, std::move(args), ctx.ReplaceNodes(newLambda.Body().Ptr(), replaces));
    }

    auto apply = flatMap.Cast().Lambda().Body().Cast<TCoApply>();
    for (auto arg : apply.Args()) {
        if (arg.Ref().Type() == NYql::TExprNode::Argument) {
            auto oldMember = flatMap.Cast().Input().Cast<TCoMember>();
            auto newMember = Build<TCoMember>(ctx, pos)
                .Name().Build(NTableIndex::NKMeans::CentroidColumn)
                .Struct(oldMember.Struct())
            .Done();
            replaces.emplace(arg.Raw(), newMember.Ptr());
        } else {
            targetVectorExpr = arg.Ptr();
        }
    }
    return ctx.NewLambda(pos,
        std::move(args),
        ctx.ReplaceNodes(TExprNode::TListType{apply.Ptr()}, replaces));
}

void RemapIdToParent(TExprContext& ctx, TPositionHandle pos, TExprNodePtr& read) {
    auto mapArg = Build<TCoArgument>(ctx, pos)
        .Name("mapArg")
    .Done();
    TVector<TExprBase> mapMembers{
        Build<TCoNameValueTuple>(ctx, pos)
            .Name().Build(NTableIndex::NKMeans::ParentColumn)
            .Value<TCoMember>().Struct(mapArg)
                .Name().Build(NTableIndex::NKMeans::IdColumn)
            .Build()
        .Done()
    };

    read = Build<TCoMap>(ctx, pos)
        .Input(read)
        .Lambda()
            .Args({mapArg})
            .template Body<TCoAsStruct>().Add(mapMembers).Build()
        .Build()
    .Done().Ptr();
}

void VectorReadLevel(
    const TIndexDescription& indexDesc, TExprContext& ctx, TPositionHandle pos,
    const TExprNodePtr& lambda, const TCoTopBase& top, const TKqpTable& levelTable, const TCoAtomList& levelColumns,
    const TExprNodePtr& levelTopCount, const TCoNameValueTupleList& streamLookupSettings, TExprNodePtr& read)
{
    const auto& settings = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(indexDesc.SpecializedIndexDescription)
        .settings();
    const auto levels = std::max<ui32>(1, settings.levels());
    Y_ENSURE(levels >= 1);

    for (ui32 level = 1;; ++level) {
        read = Build<TCoTop>(ctx, pos)
            .Input(read)
            .KeySelectorLambda(lambda)
            .SortDirections(top.SortDirections())
            .Count(levelTopCount)
        .Done().Ptr();

        RemapIdToParent(ctx, pos, read);

        if (level == levels) {
            break;
        }

        read = Build<TKqlStreamLookupTable>(ctx, pos)
            .Table(levelTable)
            .LookupKeys(read)
            .Columns(levelColumns)
            .Settings(streamLookupSettings)
            .Done().Ptr();
    }
}

void VectorReadWithPushdown(
    TExprContext& ctx, TPositionHandle pos,
    const TKqpTable& targetTable,
    const TIntrusivePtr<TKikimrTableMetadata> & mainTableMeta,
    const TCoAtomList& mainColumns,
    const TKqpStreamLookupSettings& pushdownSettings,
    TExprNodePtr& read)
{
    THashSet<TStringBuf> cols;
    for (const auto& col: mainColumns) {
        cols.insert(col.Value());
    }
    TVector<TCoAtom> columnsWithKey;
    if (pushdownSettings.VectorTopDistinct) {
        // stream lookup columns must contain primary key columns for DistinctColumns pushdown
        for (const auto& col: mainTableMeta->KeyColumnNames) {
            if (!cols.contains(col)) {
                columnsWithKey.push_back(Build<TCoAtom>(ctx, pos)
                    .Value(col)
                    .Done());
            }
        }
    }
    if (!cols.contains(pushdownSettings.VectorTopColumn)) {
        // stream lookup columns must contain vector column for VectorTop pushdown
        columnsWithKey.push_back(Build<TCoAtom>(ctx, pos)
            .Value(pushdownSettings.VectorTopColumn)
            .Done());
    }
    const auto settingsNode = pushdownSettings.BuildNode(ctx, pos);
    if (columnsWithKey.size()) {
        for (const auto& col: mainColumns) {
            columnsWithKey.push_back(col);
        }
        read = Build<TKqlStreamLookupTable>(ctx, pos)
            .Table(targetTable)
            .LookupKeys(read)
            .Columns<TCoAtomList>().Add(columnsWithKey).Build()
            .Settings(settingsNode)
            .Done().Ptr();
        read = Build<TCoExtractMembers>(ctx, pos)
            .Input(read)
            .Members(mainColumns)
            .Done().Ptr();
    } else {
        read = Build<TKqlStreamLookupTable>(ctx, pos)
            .Table(targetTable)
            .LookupKeys(read)
            .Columns(mainColumns)
            .Settings(settingsNode)
            .Done().Ptr();
    }
}

void VectorReadMain(
    TExprContext& ctx, TPositionHandle pos,
    const TKqpTable& postingTable,
    const TIntrusivePtr<TKikimrTableMetadata> & postingTableMeta,
    const TKqpTable& mainTable,
    const TIntrusivePtr<TKikimrTableMetadata> & mainTableMeta,
    const TCoAtomList& mainColumns,
    const TKqpStreamLookupSettings& pushdownSettings,
    TExprNodePtr& read)
{
    // vector is not covered => lookup posting + lookup main with pushdown
    // vector is covered but main columns are not => lookup posting with pushdown + lookup main
    // vector and main columns are covered => lookup posting with pushdown

    const bool isVectorCovered = postingTableMeta->Columns.contains(pushdownSettings.VectorTopColumn);
    const bool isCovered = CheckIndexCovering(mainColumns, postingTableMeta);

    if (isVectorCovered && isCovered) {
        VectorReadWithPushdown(ctx, pos, postingTable, mainTableMeta, mainColumns, pushdownSettings, read);
        return;
    }

    TKqpStreamLookupSettings settings;
    settings.Strategy = EStreamLookupStrategyType::LookupRows;

    const auto postingColumns = BuildKeyColumnsList(pos, ctx, mainTableMeta->KeyColumnNames);

    if (!isVectorCovered) {
        read = Build<TKqlStreamLookupTable>(ctx, pos)
            .Table(postingTable)
            .LookupKeys(read)
            .Columns(postingColumns)
            .Settings(settings.BuildNode(ctx, pos))
        .Done().Ptr();

        VectorReadWithPushdown(ctx, pos, mainTable, mainTableMeta, mainColumns, pushdownSettings, read);
    } else {
        VectorReadWithPushdown(ctx, pos, postingTable, mainTableMeta, postingColumns, pushdownSettings, read);

        read = Build<TKqlStreamLookupTable>(ctx, pos)
            .Table(mainTable)
            .LookupKeys(read)
            .Columns(mainColumns)
            .Settings(settings.BuildNode(ctx, pos))
        .Done().Ptr();
    }
}

void VectorTopMain(TExprContext& ctx, const TCoTopBase& top, TExprNodePtr& read) {
    read = Build<TCoTopBase>(ctx, top.Pos())
        .CallableName(top.Ref().Content())
        .Input(read)
        .KeySelectorLambda(ctx.DeepCopyLambda(top.KeySelectorLambda().Ref()))
        .SortDirections(top.SortDirections())
        .Count(top.Count())
    .Done().Ptr();
}

ui32 GetKMeansTreeSearchTopSize(const TKqpOptimizeContext& kqpCtx, const bool withOverlap) {
    const ui32 defaultLevelTop = withOverlap ? 4 : 10;
    return kqpCtx.Config->KMeansTreeSearchTopSize.Get().GetOrElse(defaultLevelTop);
}

// FIXME Most of this rewriting should probably be handled in kqp/opt/physical
// Logical optimizer should only rewrite it to something like TKqlReadTableVectorIndex
// This would remove the need for skipping KqpApplyExtractMembersToReadTable based on settings.VectorTopDistinct

TExprBase DoRewriteTopSortOverKMeansTree(
    const TReadMatch& match, const TMaybeNode<TCoFlatMap>& flatMap, const TExprBase& lambdaArgs, const TExprBase& lambdaBody, const TCoTopBase& top,
    TExprContext& ctx, const TKqpOptimizeContext& kqpCtx,
    const TKikimrTableDescription& tableDesc, const TIndexDescription& indexDesc, const TKikimrTableMetadata& implTable)
{
    Y_ASSERT(TIndexDescription::IsVectorIndex(indexDesc.Type));
    const auto* levelTableDesc = &kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable.Name);
    const auto* postingTableDesc = &kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable.Next->Name);
    YQL_ENSURE(!implTable.Next->Next);
    YQL_ENSURE(levelTableDesc->Metadata->Name.EndsWith(NTableIndex::NKMeans::LevelTable));
    YQL_ENSURE(postingTableDesc->Metadata->Name.EndsWith(NTableIndex::NKMeans::PostingTable));

    const auto pos = match.Pos();

    const auto levelTable = BuildTableMeta(*levelTableDesc->Metadata, pos, ctx);
    const auto postingTable = BuildTableMeta(*postingTableDesc->Metadata, pos, ctx);
    const auto mainTable = BuildTableMeta(*tableDesc.Metadata, pos, ctx);

    const auto levelColumns = BuildKeyColumnsList(pos, ctx,
            std::initializer_list<std::string_view>{NTableIndex::NKMeans::IdColumn, NTableIndex::NKMeans::CentroidColumn});
    const auto& mainColumns = match.Columns();

    TNodeOnNodeOwnedMap replaces;
    TExprNode::TPtr targetVector;
    const auto levelLambda = LevelLambdaFrom(indexDesc, ctx, pos, replaces, lambdaArgs, lambdaBody, targetVector);

    auto listType = Build<TCoListType>(ctx, pos)
        .ItemType<TCoStructType>()
            .Add<TExprList>()
                .Add<TCoAtom>()
                    .Value(NTableIndex::NKMeans::ParentColumn)
                .Build()
                .Add<TCoDataType>()
                .Type()
                    .Value("Uint64")
                .Build()
            .Build()
            .Build()
        .Build()
    .Done();

    // Is it best way to do `SELECT FROM levelTable WHERE first_pk_column = 0`?
    auto lookupKey = Build<TCoAsStruct>(ctx, pos)
        .Add()
            .Add<TCoAtom>()
                .Value(NTableIndex::NKMeans::ParentColumn)
            .Build()
            .Add<TCoUint64>()
                .Literal()
                    .Value("0")
                .Build()
            .Build()
        .Build()
        .Done();

    auto lookupKeys = Build<TCoList>(ctx, pos)
        .ListType(listType)
        .FreeArgs()
            .Add(lookupKey)
        .Build()
    .Done();

    const auto& kmeansDesc = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(indexDesc.SpecializedIndexDescription);
    const bool withOverlap = kmeansDesc.settings().overlap_clusters() > 1;
    const auto levelTop = GetKMeansTreeSearchTopSize(kqpCtx, withOverlap);

    TKqpStreamLookupSettings settings;
    settings.Strategy = EStreamLookupStrategyType::LookupRows;
    settings.VectorTopColumn = NTableIndex::NKMeans::CentroidColumn;
    settings.VectorTopIndex = indexDesc.Name;
    settings.VectorTopTarget = targetVector;
    settings.VectorTopLimit = ctx.Builder(pos).Callable("Uint64").Atom(0, std::to_string(levelTop), TNodeFlags::Default).Seal().Build();
    auto settingsNode = settings.BuildNode(ctx, pos);

    auto read = Build<TKqlStreamLookupTable>(ctx, pos)
        .Table(levelTable)
        .LookupKeys(lookupKeys)
        .Columns(levelColumns)
        .Settings(settingsNode)
        .Done().Ptr();

    VectorReadLevel(indexDesc, ctx, pos, levelLambda, top, levelTable, levelColumns, settings.VectorTopLimit, settingsNode, read);

    settings.VectorTopColumn = indexDesc.KeyColumns.back();
    settings.VectorTopLimit = top.Count().Ptr();
    settings.VectorTopDistinct = withOverlap;
    VectorReadMain(ctx, pos, postingTable, postingTableDesc->Metadata, mainTable, tableDesc.Metadata, mainColumns, settings, read);

    if (flatMap) {
        read = Build<TCoFlatMap>(ctx, flatMap.Cast().Pos())
            .Input(read)
            .Lambda(ctx.DeepCopyLambda(flatMap.Cast().Lambda().Ref()))
        .Done().Ptr();
    }

    VectorTopMain(ctx, top, read);

    return TExprBase{read};
}

struct THnswReadColumns {
    TVector<TCoAtom> Covered;
    TVector<TCoAtom> Missing;
};

THnswReadColumns SplitHnswReadColumns(const TCoAtomList& columns, const TKikimrTableMetadata& posting) {
    THnswReadColumns result;
    for (const auto& column : columns) {
        auto& output = posting.Columns.contains(column.StringValue()) ? result.Covered : result.Missing;
        output.push_back(column);
    }
    return result;
}

TExprBase LookupHnswRows(const TKqpTable& table, std::span<const TString> keys, const TCoAtomList& columns,
    const TExprBase& rows, TExprContext& ctx, TPositionHandle pos, bool uniqueKeys = false)
{
    const auto row = ctx.NewArgument(pos, "row");
    TExprNode::TListType keyMembers;
    for (const auto& key : keys) {
        keyMembers.push_back(ctx.NewList(pos, {ctx.NewAtom(pos, key),
            ctx.NewCallable(pos, "Member", {row, ctx.NewAtom(pos, key)})}));
    }
    const auto input = ctx.NewCallable(pos, "Map", {rows.Ptr(),
        ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), ctx.NewList(pos, {
            row, ctx.NewCallable(pos, "Just", {ctx.NewCallable(pos, "AsStruct", std::move(keyMembers))})}))});
    TKqpStreamLookupSettings lookupSettings;
    lookupSettings.Strategy = EStreamLookupStrategyType::LookupJoinRows;
    lookupSettings.AllowNullKeysPrefixSize = keys.size();
    lookupSettings.LookupJoinUniqueKeys = uniqueKeys;
    return Build<TKqlStreamLookupTable>(ctx, pos)
        .Table(table)
        .LookupKeys(TExprBase(input))
        .Columns(columns)
        .Settings(lookupSettings.BuildNode(ctx, pos))
        .Done();
}

// Flatten matching lookups while retaining values from the left row.
template <typename TBuildRow>
TExprBase MapMatchedHnswRows(const TExprBase& joined, TBuildRow buildRow,
    TExprContext& ctx, TPositionHandle pos)
{
    const auto joinArg = ctx.NewArgument(pos, "joinedRow");
    const auto right = ctx.NewArgument(pos, "rightRow");
    const auto left = ctx.NewCallable(pos, "Nth", {joinArg, ctx.NewAtom(pos, "0")});
    const auto mainBody = ctx.NewCallable(pos, "Just", {buildRow(left, right)});
    const auto joinBody = ctx.NewCallable(pos, "FlatMap", {
        ctx.NewCallable(pos, "Nth", {joinArg, ctx.NewAtom(pos, "1")}),
        ctx.NewLambda(pos, ctx.NewArguments(pos, {right}), TExprNode::TPtr(mainBody))});
    return TExprBase(ctx.NewCallable(pos, "FlatMap", {joined.Ptr(),
        ctx.NewLambda(pos, ctx.NewArguments(pos, {joinArg}), TExprNode::TPtr(joinBody))}));
}

TExprBase LookupMissingHnswColumns(const TKqpTable& table, const TKikimrTableMetadata& main,
    const TCoAtomList& columns, const TVector<TCoAtom>& lookupColumns,
    const TExprBase& rows, TExprContext& ctx, TPositionHandle pos)
{
    const auto missing = Build<TCoAtomList>(ctx, pos).Add(lookupColumns).Done();
    const auto joined = LookupHnswRows(table, main.KeyColumnNames, missing, rows, ctx, pos);
    THashSet<TStringBuf> missingNames;
    for (const auto& column : missing) {
        missingNames.insert(column.Value());
    }
    return MapMatchedHnswRows(joined, [&](const auto& posting, const auto& mainRow) {
        TExprNode::TListType members;
        for (const auto& column : columns) {
            members.push_back(ctx.NewList(pos, {column.Ptr(), ctx.NewCallable(pos, "Member", {
                missingNames.contains(column.Value()) ? mainRow : posting, column.Ptr()})}));
        }
        return ctx.NewCallable(pos, "AsStruct", std::move(members));
    }, ctx, pos);
}

TExprBase BuildHnswSearchRead(const TKqlReadTableVectorIndex& search, const TIndexDescription& index,
    const TKqpOptimizeContext& kqpCtx, TExprContext& ctx)
{
    if (index.Type != TIndexDescription::EType::GlobalSyncHnsw) {
        return search;
    }
    const auto& main = *GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, search.Table().Path()).Metadata;
    const auto postingPath = TStringBuilder() << main.Name << "/" << index.Name << "/" << NTableIndex::NKMeans::PostingTable;
    const auto& posting = *kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, postingPath).Metadata;
    const auto [covered, missing] = SplitHnswReadColumns(search.Columns(), posting);
    if (missing.empty()) {
        return search;
    }

    const auto pos = search.Pos();
    const auto coveredColumns = MergeColumns(Build<TCoAtomList>(ctx, pos).Add(covered).Done(),
        main.KeyColumnNames, ctx);
    auto postingSearch = TExprBase(ctx.ChangeChild(search.Ref(), TKqlReadTableVectorIndex::idx_Columns, coveredColumns.Ptr()));
    return LookupMissingHnswColumns(search.Table(), main, search.Columns(), missing, postingSearch, ctx, pos);
}

TExprBase DoRewriteTopSortOverKMeansTreeToVectorSearch(
    const TReadMatch& match, const TMaybeNode<TCoFlatMap>& flatMap, const TExprBase& lambdaArgs, const TExprBase& lambdaBody, const TCoTopBase& top,
    TExprContext& ctx, const TKqpOptimizeContext& kqpCtx, const TIndexDescription& indexDesc,
    const TKikimrTableMetadata* postingTable)
{
    YQL_ENSURE(TIndexDescription::IsVectorIndex(indexDesc.Type), "expected a distributed vector index");

    const auto pos = match.Pos();

    // Extract the target (query) vector from the sort lambda.
    TNodeOnNodeOwnedMap replaces;
    TExprNode::TPtr targetVector;
    LevelLambdaFrom(indexDesc, ctx, pos, replaces, lambdaArgs, lambdaBody, targetVector);
    YQL_ENSURE(targetVector, "failed to extract the target vector from the sort lambda");

    // Ensure the embedding column is among the read columns so the actor can rank rows
    // even if it is not part of the final projection.
    const auto& embeddingColumn = indexDesc.KeyColumns.back();
    TVector<TCoAtom> columns;
    bool hasEmbedding = false;
    for (const auto& col : match.Columns()) {
        columns.push_back(col);
        if (col.Value() == embeddingColumn) {
            hasEmbedding = true;
        }
    }
    if (!hasEmbedding) {
        columns.push_back(Build<TCoAtom>(ctx, pos).Value(embeddingColumn).Done());
    }

    const auto search = Build<TKqlReadTableVectorIndex>(ctx, pos)
        .Table(match.Table())
        .Index(ctx.NewAtom(pos, indexDesc.Name))
        .Columns<TCoAtomList>().Add(columns).Build()
        .TopK(top.Count())
        .TargetVector(TExprBase{targetVector})
        .Done();
    auto read = BuildHnswSearchRead(search, indexDesc, kqpCtx, ctx).Ptr();

    const auto& settings = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(indexDesc.SpecializedIndexDescription).settings().settings();
    const TString scoreColumn = "__ydb_vector_score";
    const bool covered = postingTable && AllOf(columns, [&](const auto& column) {
        return postingTable->Columns.contains(column.Value());
    });
    const bool distanceInProjection = flatMap && lambdaArgs.Raw() == flatMap.Cast().Lambda().Args().Raw();
    const auto projection = flatMap.Lambda().Body().Maybe<TCoJust>().Input().Maybe<TCoAsStruct>();
    const bool passthroughProjection = projection && AnyOf(projection.Cast().Args(), [&](const auto& item) {
        const auto field = TCoNameValueTuple{item};
        const auto member = field.Value().Maybe<TCoMember>();
        return field.Name().Value() == embeddingColumn && member
            && member.Cast().Name().Value() == embeddingColumn
            && member.Cast().Struct().Raw() == flatMap.Cast().Lambda().Args().Arg(0).Raw();
    }) && AllOf(projection.Cast().Args(), [&](const auto& item) {
        return TCoNameValueTuple{item}.Name().Value() != scoreColumn;
    });
    const bool simpleProjection = !flatMap || (flatMap.Cast().Lambda().Body().Maybe<TCoJust>()
        && (distanceInProjection || passthroughProjection));
    const bool ranked = kqpCtx.Config->HNSWReturnScores.Get().GetOrElse(false)
        && indexDesc.Type == TIndexDescription::EType::GlobalSyncHnsw
        && (settings.metric() == Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN
            || settings.metric() == Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT)
        && settings.vector_type() == Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT
        && covered && simpleProjection
        && !kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, match.Table().Path()).Metadata->Columns.contains(scoreColumn)
        && !postingTable->Columns.contains(scoreColumn)
        && AllOf(columns, [&](const auto& c) { return c.Value() != scoreColumn; });
    auto topNode = top.Ptr();
    TVector<TCoAtom> projectedColumns;
    if (ranked) {
        columns.push_back(Build<TCoAtom>(ctx, pos).Value(scoreColumn).Done());
        read = Build<TKqlReadTableVectorIndex>(ctx, pos)
            .Table(match.Table()).Index(ctx.NewAtom(pos, indexDesc.Name))
            .Columns<TCoAtomList>().Add(columns).Build()
            .TopK(top.Count()).TargetVector(TExprBase{targetVector})
            .PrefixRows<TCoVoid>().Build().ScoreColumn().Build(scoreColumn)
            .Done().Ptr();
        const auto score = Build<TCoMember>(ctx, pos)
            .Struct(TExprBase{lambdaArgs.Ref().ChildPtr(0)}).Name().Build(scoreColumn).Done();
        if (flatMap && distanceInProjection) {
            read = ctx.NewCallable(flatMap.Cast().Pos(), "FlatMap", {
                read, ctx.ReplaceNode(flatMap.Cast().Lambda().Ptr(), lambdaBody.Ref(), score.Ptr())});
        } else if (flatMap) {
            // Carry the shard score through a projection such as an ID cast.
            // Require the embedding to pass through unchanged, since the outer
            // sort was matched against that projected embedding.
            auto fields = projection.Cast().Ref().ChildrenList();
            for (const auto& field : projection.Cast().Args()) {
                projectedColumns.push_back(TCoNameValueTuple{field}.Name());
            }
            fields.push_back(Build<TCoNameValueTuple>(ctx, pos).Name().Build(scoreColumn)
                .Value<TCoMember>().Struct(flatMap.Cast().Lambda().Args().Arg(0))
                    .Name().Build(scoreColumn).Build().Done().Ptr());
            auto extended = ctx.ChangeChildren(projection.Cast().Ref(), std::move(fields));
            read = ctx.NewCallable(flatMap.Cast().Pos(), "FlatMap", {
                read, ctx.ReplaceNode(flatMap.Cast().Lambda().Ptr(), projection.Cast().Ref(), extended)});
            topNode = ctx.ReplaceNode(std::move(topNode), lambdaBody.Ref(), score.Ptr());
        } else {
            topNode = ctx.ReplaceNode(std::move(topNode), lambdaBody.Ref(), score.Ptr());
        }
    } else if (flatMap) {
        read = Build<TCoFlatMap>(ctx, flatMap.Cast().Pos())
            .Input(read)
            .Lambda(ctx.DeepCopyLambda(flatMap.Cast().Lambda().Ref()))
        .Done().Ptr();
    }

    VectorTopMain(ctx, TCoTopBase{topNode}, read);
    if (ranked && flatMap && !distanceInProjection) {
        read = Build<TCoExtractMembers>(ctx, pos).Input(read)
            .Members<TCoAtomList>().Add(projectedColumns).Build().Done().Ptr();
    } else if (ranked && !flatMap) {
        // The score belongs to the internal search/sort, not the SQL result.
        // In particular SELECT * must retain exactly the original row schema.
        columns.pop_back();
        read = Build<TCoExtractMembers>(ctx, pos).Input(read)
            .Members<TCoAtomList>().Add(columns).Build().Done().Ptr();
    }

    return TExprBase{read};
}

// The extracted target can contain its own lambdas, but it must not
// reference a row argument outside the target expression.
bool HasFreeArguments(const TExprNode::TPtr& expr) {
    TNodeSet bound;
    VisitExpr(expr, [&](const TExprNode::TPtr& node) {
        if (node->IsLambda()) {
            for (const auto& arg : node->Head().Children()) {
                bound.insert(arg.Get());
            }
        }
        return true;
    });
    return bool(FindNode(expr, [&](const TExprNode::TPtr& node) {
        return node->IsArgument() && !bound.contains(node.Get());
    }));
}

// Restrict how the expression can consume the input row. Direct field
// accesses are sufficient for predicate pushdown and for composing the sort key.
template<typename TCheck>
bool CheckRowMembers(const TExprNode::TPtr& expr, const TExprNode* row, TCheck check) {
    bool supported = true;
    VisitExpr(expr, [&](const TExprNode::TPtr& node) {
        if (!supported || node.Get() == row) {
            supported = false;
            return false;
        }
        if (const auto member = TMaybeNode<TCoMember>(node); member && member.Cast().Struct().Raw() == row) {
            supported = check(member.Cast());
            return false;
        }
        return true;
    });
    return supported;
}

TMaybeNode<TCoLambda> GetCoveredHnswSortKey(const TCoLambda& filter, const TCoOptionalIf& conditional,
    const TCoLambda& key, const TKikimrTableMetadata& posting, TExprContext& ctx)
{
    const auto row = filter.Args().Arg(0);
    const auto covered = [&](const TCoMember& member) {
        return posting.Columns.contains(member.Name().StringValue());
    };
    if (!CheckRowMembers(conditional.Predicate().Ptr(), row.Raw(), covered)) {
        return {};
    }

    const auto projected = conditional.Value();
    TNodeOnNodeOwnedMap replacements;
    if (projected.Raw() == row.Raw()) {
        if (!CheckRowMembers(key.Body().Ptr(), key.Args().Arg(0).Raw(), covered)) {
            return {};
        }
        replacements.emplace(key.Args().Arg(0).Raw(), row.Ptr());
    } else {
        const auto fields = projected.Maybe<TCoAsStruct>();
        if (!fields || !CheckRowMembers(key.Body().Ptr(), key.Args().Arg(0).Raw(), [&](const TCoMember& member) {
            for (const auto& field : fields.Cast()) {
                if (field.Item(0).Cast<TCoAtom>().Value() == member.Name().Value()) {
                    const auto value = field.Item(1).Ptr();
                    if (!CheckRowMembers(value, row.Raw(), covered)) {
                        return false;
                    }
                    replacements.emplace(member.Raw(), value);
                    return true;
                }
            }
            return false;
        })) {
            return {};
        }
    }

    auto sortKey = ctx.ReplaceNodes(key.Body().Ptr(), replacements);
    if (sortKey->HasSideEffects() || FindNode(sortKey, [](const auto& node) {
        return TCoNonDeterministicBase::Match(node.Get()) && !IsQueryBoundNonDeterministic(*node);
    })) {
        // The winning rows are projected and sorted again after the lookup.
        return {};
    }
    return NewLambdaFrom(ctx, key.Pos(), replacements, filter.Args().Ref(), TExprBase(sortKey));
}

TExprBase DeduplicateHnswPostings(const TExprBase& rows, const TKikimrTableDescription& main,
    const TCoAtomList& columns, TExprContext& ctx, TPositionHandle pos)
{
    // Group by the full primary key. Covered values are identical across
    // a row's postings; SOME preserves them without using them as hash keys.
    // Aggregate lowers to the distributed grouping pipeline.
    const THashSet<TString> keyColumns(main.Metadata->KeyColumnNames.begin(),
        main.Metadata->KeyColumnNames.end());
    TExprNode::TListType handlers;
    for (const auto& column : columns) {
        if (keyColumns.contains(TString(column.Value()))) {
            continue;
        }
        handlers.push_back(ctx.Builder(pos)
            .List()
                .Atom(0, column.Value())
                .Callable(1, "AggApply")
                    .Atom(0, "some")
                    .Callable(1, "ListItemType").Callable(0, "TypeOf").Add(0, rows.Ptr()).Seal().Seal()
                    .Lambda(2).Param("row").Callable("Member").Arg(0, "row").Atom(1, column.Value()).Seal().Seal()
                .Seal()
            .Seal().Build());
    }
    return TExprBase(ctx.NewCallable(pos, "Aggregate", {
        rows.Ptr(), BuildKeyColumnsList(main, pos, ctx).Ptr(),
        ctx.NewList(pos, std::move(handlers)), ctx.NewList(pos, {})}));
}

bool IsFrozenHnsw(const TIndexDescription& index) {
    if (index.Type != TIndexDescription::EType::GlobalSyncHnsw) {
        return false;
    }
    const auto& settings = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(
        index.SpecializedIndexDescription).GetSettings();
    return settings.has_autoupdate() && !settings.autoupdate();
}

TExprBase ValidateHnswTarget(const TIndexDescription& index, const TCoTopBase& top,
    const TExprNode::TPtr& target, TExprContext& ctx, TPositionHandle pos)
{
    const auto& settings = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(
        index.SpecializedIndexDescription).GetSettings().settings();

    const auto empty = ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, "")});
    const auto bytes = ctx.NewCallable(pos, "Coalesce", {target, empty});

    const auto format = ctx.NewCallable(pos, "Uint8", {ctx.NewAtom(pos, ToString(static_cast<ui32>(NKMeans::GetVectorFormat(settings))))});
    const auto dimension = ctx.NewCallable(pos, "Uint32", {ctx.NewAtom(pos, ToString(settings.vector_dimension()))});
    const auto udf = ctx.NewCallable(pos, "Udf", {ctx.NewAtom(pos, "Knn.VectorFormatError")});
    const auto diagnostic = ctx.NewCallable(pos, "Apply", {udf, bytes, format, dimension});
    const auto messagePrefix = ctx.NewCallable(pos, "Utf8", {ctx.NewAtom(pos, "Target vector has invalid format: ")});
    const auto emptyMessage = ctx.NewCallable(pos, "Utf8", {ctx.NewAtom(pos, "")});
    const auto diagnosticText = ctx.NewCallable(pos, "Coalesce", {diagnostic, emptyMessage});
    const auto validLimit = Build<TKqpEnsure>(ctx, pos)
        .Value(top.Count())
        .Predicate(ctx.NewCallable(pos, "Not", {ctx.NewCallable(pos, "Exists", {diagnostic})}))
        .IssueCode().Build(ToString(static_cast<ui32>(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_BAD_REQUEST)))
        .Message(ctx.NewCallable(pos, "Concat", {messagePrefix, diagnosticText}))
        .Done();

    const auto zero = ctx.NewCallable(pos, "Uint64", {ctx.NewAtom(pos, "0")});
    const auto emptyLimit = ctx.NewCallable(pos, "==", {top.Count().Ptr(), zero});
    const auto emptyTarget = ctx.NewCallable(pos, "==", {bytes, empty});
    return TExprBase(ctx.NewCallable(pos, "If", {emptyLimit, zero,
        ctx.NewCallable(pos, "If", {emptyTarget, zero, validLimit.Ptr()})}));
}

TExprBase ReadWithHnswTarget(const TReadMatch& match, const TKikimrTableDescription& table,
    const TCoAtomList& columns, const TExprBase& validatedLimit, TExprContext& ctx)
{
    const auto pos = match.Pos();
    const auto tableNode = BuildTableMeta(*table.Metadata, pos, ctx);
    const auto zero = Build<TCoUint64>(ctx, pos).Literal().Build("0").Done();
    const auto usable = ctx.NewCallable(pos, "!=", {validatedLimit.Ptr(), zero.Ptr()});
    if (!match.FullScan()) {
        // Preserve an existing key range. The limit is independent of the rows.
        const auto all = Build<TCoUint64>(ctx, pos).Literal().Build(ToString(Max<ui64>())).Done();
        return Build<TCoTake>(ctx, pos)
            .Input(match.BuildRead(ctx, tableNode, columns))
            .Count(ctx.NewCallable(pos, "If", {usable, all.Ptr(), zero.Ptr()}))
            .Done();
    }

    TExprNode::TListType boundaryItems;
    for (const auto& key : table.Metadata->KeyColumnNames) {
        const auto* type = ctx.MakeType<TOptionalExprType>(table.GetColumnType(key));
        boundaryItems.push_back(ctx.NewCallable(pos, "Nothing", {ExpandType(pos, *type, ctx)}));
    }
    boundaryItems.push_back(Build<TCoInt32>(ctx, pos).Literal().Build("0").Done().Ptr());
    const auto boundary = ctx.NewList(pos, std::move(boundaryItems));
    const auto fullRange = ctx.NewCallable(pos, "AsRange", {ctx.NewList(pos, {boundary, boundary})});
    const auto ranges = ctx.NewCallable(pos, "RangeFinalize", {
        ctx.NewCallable(pos, "If", {usable, fullRange, ctx.NewCallable(pos, "RangeEmpty", {})})});
    return Build<TKqlReadTableRanges>(ctx, pos)
        .Table(tableNode)
        .Columns(columns)
        .Ranges(ranges)
        .Settings(match.Settings())
        .ExplainPrompt(TKqpReadTableExplainPrompt().BuildNode(ctx, pos))
        .Done();
}

TExprBase ReadHnswPrefix(const TReadMatch& match, const TKikimrTableDescription& prefix,
    const TKikimrTableDescription& main, const TCoAtomList& columns, const TCoLambda& filter, const TExprBase& validatedLimit,
    TExprContext& ctx, TTypeAnnotationContext& typesCtx, const TKqpOptimizeContext& kqpCtx)
{
    if (match.FullScan() && kqpCtx.Config->GetOptPredicateExtract() != EOptionalFlag::Disabled) {
        TPredicateExtractorSettings settings;
        settings.HaveNextValueCallable = true;
        if (const auto maxRanges = kqpCtx.Config->GetExtractPredicateRangesLimit()) {
            settings.MaxRanges = maxRanges;
        }
        if (kqpCtx.QueryCtx->RuntimeParameterSizeLimitSatisfied && kqpCtx.QueryCtx->RuntimeParameterSizeLimit > 0) {
            settings.ExternalParameterMaxSize = kqpCtx.QueryCtx->RuntimeParameterSizeLimit;
        }
        auto extractor = MakePredicateRangeExtractor(settings);
        THashSet<TString> possibleKeys;
        YQL_ENSURE(main.SchemeNode);
        const auto& mainType = *main.SchemeNode->Cast<TStructExprType>();
        TVector<const TItemExprType*> fields(mainType.GetItems().begin(), mainType.GetItems().end());
        const auto& keys = prefix.Metadata->KeyColumnNames;
        for (const auto& key : keys) {
            if (!mainType.FindItem(key)) {
                fields.push_back(ctx.MakeType<TItemExprType>(key, prefix.GetColumnType(key)));
            }
        }
        // The predicate is typed against the base row, and range boundaries
        // must also include the prefix table's generated key suffix.
        Sort(fields, TStructExprType::TItemLess{});
        const auto* rowType = ctx.MakeType<TStructExprType>(fields);
        if (extractor->Prepare(filter.Ptr(), *rowType, possibleKeys, ctx, typesCtx)) {
            auto range = extractor->BuildComputeNode(keys, ctx, typesCtx);
            if (range.ComputeNode) {
                const auto pos = match.Pos();
                const auto zero = Build<TCoUint64>(ctx, pos).Literal().Build("0").Done();
                const auto usable = ctx.NewCallable(pos, "!=", {validatedLimit.Ptr(), zero.Ptr()});
                YQL_ENSURE(range.ComputeNode->IsCallable("RangeFinalize"));
                auto ranges = ctx.NewCallable(pos, "RangeFinalize", {
                    ctx.NewCallable(pos, "If", {usable, range.ComputeNode->HeadPtr(),
                        ctx.NewCallable(pos, "RangeEmpty", {})})});
                TKqpReadTableExplainPrompt prompt;
                for (size_t i = 0; i < range.UsedPrefixLen; ++i) {
                    prompt.UsedKeyColumns.push_back(keys[i]);
                }
                prompt.SetPointPrefixLen(range.PointPrefixLen);
                if (range.ExpectedMaxRanges) {
                    prompt.SetExpectedMaxRanges(*range.ExpectedMaxRanges);
                }
                return Build<TKqlReadTableRanges>(ctx, pos)
                    .Table(BuildTableMeta(*prefix.Metadata, pos, ctx))
                    .Columns(columns)
                    .Ranges(ranges)
                    .Settings(match.Settings())
                    .ExplainPrompt(prompt.BuildNode(ctx, pos))
                    .Done();
            }
        }
    }
    return ReadWithHnswTarget(match, prefix, columns, validatedLimit, ctx);
}

TExprBase RewriteFilteredHnswScan(const TReadMatch& match, const TMaybeNode<TCoFlatMap>& flatMap,
    const TExprNode::TPtr& target, bool usesOriginalEmbedding, const TCoTopBase& top,
    TExprContext& ctx, const TKikimrTableDescription& tableDesc,
    const TKikimrTableDescription& posting, const TIndexDescription& indexDesc)
{
    // Scan index members exactly so WHERE runs before LIMIT.
    const auto pos = match.Pos();
    const auto [coveredColumns, lookupColumns] = SplitHnswReadColumns(match.Columns(), *posting.Metadata);
    const auto columns = MergeColumns(Build<TCoAtomList>(ctx, pos).Add(coveredColumns).Done(),
        tableDesc.Metadata->KeyColumnNames, ctx);
    const auto& settings = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(
        indexDesc.SpecializedIndexDescription).GetSettings();
    auto rows = usesOriginalEmbedding && target && !HasFreeArguments(target)
        ? ReadWithHnswTarget(match, posting, columns, ValidateHnswTarget(indexDesc, top, target, ctx, pos), ctx)
        : match.BuildRead(ctx, BuildTableMeta(*posting.Metadata, pos, ctx), columns);

    if (settings.overlap_clusters() > 1) {
        rows = DeduplicateHnswPostings(rows, tableDesc, columns, ctx, pos);
    }

    // A frozen posting may outlive its base row. Resolve those rows before
    // LIMIT so a dangling key cannot consume a winning slot.
    if ((!settings.has_autoupdate() || settings.autoupdate()) && !lookupColumns.empty() && flatMap) {
        const auto filter = flatMap.Cast().Lambda();
        if (const auto conditional = filter.Body().Maybe<TCoOptionalIf>()) {
            const auto optional = conditional.Cast();
            if (const auto key = GetCoveredHnswSortKey(filter, optional, top.KeySelectorLambda(), *posting.Metadata, ctx)) {
                const auto row = filter.Args().Arg(0);
                TNodeOnNodeOwnedMap replacements;
                const auto predicate = ctx.NewCallable(pos, "OptionalIf", {optional.Predicate().Ptr(), row.Ptr()});
                auto eligible = Build<TCoFlatMap>(ctx, pos)
                    .Input(rows)
                    .Lambda(NewLambdaFrom(ctx, pos, replacements, filter.Args().Ref(), TExprBase(predicate)))
                    .Done();
                auto winners = Build<TCoTopBase>(ctx, pos)
                    .CallableName(top.Ref().Content())
                    .Input(eligible)
                    .Count(top.Count())
                    .SortDirections(top.SortDirections())
                    .KeySelectorLambda(key.Cast())
                    .Done();
                auto fetched = LookupMissingHnswColumns(match.Table(), *tableDesc.Metadata,
                    match.Columns(), lookupColumns, winners, ctx, pos);
                auto read = Build<TCoMap>(ctx, pos)
                    .Input(fetched)
                    .Lambda(NewLambdaFrom(ctx, pos, replacements, filter.Args().Ref(), optional.Value()))
                    .Done().Ptr();
                // The distributed lookup may reorder the winning rows.
                VectorTopMain(ctx, top, read);
                return TExprBase(read);
            }
        }
    }

    if (!lookupColumns.empty()) {
        rows = LookupMissingHnswColumns(match.Table(), *tableDesc.Metadata, match.Columns(),
            lookupColumns, rows, ctx, pos);
    } else {
        rows = Build<TCoExtractMembers>(ctx, pos).Input(rows).Members(match.Columns()).Done();
    }
    auto read = rows.Ptr();
    if (flatMap) {
        read = Build<TCoFlatMap>(ctx, flatMap.Cast().Pos())
            .Input(read)
            .Lambda(ctx.DeepCopyLambda(flatMap.Cast().Lambda().Ref()))
            .Done().Ptr();
    }
    VectorTopMain(ctx, top, read);
    return TExprBase(read);
}

template<typename T>
TExprBase FilterLeafRows(const TExprBase& read, TExprContext& ctx, TPositionHandle pos) {
    auto leafFlag = Build<TCoUint64>(ctx, pos)
        .Literal()
            .Value(std::to_string(NTableIndex::NKMeans::PostingParentFlag)) // "9223372036854775808"
            .Build()
        .Done();
    auto prefixRowArg = ctx.NewArgument(pos, "prefixRow");
    auto prefixCluster = Build<TCoMember>(ctx, pos)
        .Struct(prefixRowArg)
        .Name().Build(NTableIndex::NKMeans::ParentColumn)
        .Done();
    return Build<TCoFlatMap>(ctx, pos)
        .Input(read)
        .Lambda()
            .Args({prefixRowArg})
            .Body<TCoOptionalIf>()
                .Predicate<T>()
                    .Left(prefixCluster)
                    .Right(leafFlag)
                    .Build()
                .Value(prefixRowArg)
                .Build()
            .Build()
        .Done();
}

bool PreservesVectorSortColumn(const TMaybeNode<TCoFlatMap>& flatMap, TStringBuf column) {
    if (!flatMap) {
        return true;
    }
    const auto lambda = flatMap.Cast().Lambda();
    const auto body = lambda.Body();
    const auto value = body.Maybe<TCoJust>() ? body.Cast<TCoJust>().Input()
        : body.Maybe<TCoOptionalIf>() ? body.Cast<TCoOptionalIf>().Value() : body;
    const auto row = lambda.Args().Arg(0);
    if (value.Raw() == row.Raw()) {
        return true;
    }
    if (const auto fields = value.Maybe<TCoAsStruct>()) {
        for (const auto& field : fields.Cast()) {
            if (field.Item(0).Cast<TCoAtom>().Value() == column) {
                const auto member = field.Item(1).Maybe<TCoMember>();
                return member && member.Cast().Struct().Raw() == row.Raw() && member.Cast().Name().Value() == column;
            }
        }
    }
    return false;
}

TCoAtomList GetPrefixedVectorReadColumns(const TReadMatch& match, const TIndexDescription& index,
    const TCoLambda& lambda, const TCoOptionalIf& conditional, TExprContext& ctx)
{
    const auto prefixEnd = index.KeyColumns.end() - 1;
    THashSet<TStringBuf> projected;
    if (!CheckRowMembers(conditional.Value().Ptr(), lambda.Args().Arg(0).Raw(), [&](const TCoMember& member) {
        projected.insert(member.Name().Value());
        return true;
    })) {
        return match.Columns();
    }

    TVector<TCoAtom> columns;
    for (const auto& column : match.Columns()) {
        if (projected.contains(column.Value())
                || std::find(index.KeyColumns.begin(), prefixEnd, column.Value()) == prefixEnd) {
            columns.push_back(column);
        }
    }
    return Build<TCoAtomList>(ctx, match.Pos()).Add(columns).Done();
}

size_t GetPrefixedVectorLevelTop(const TCoLambda& filter, const TKikimrTableDescription& main,
    const TVector<TString>& prefixKeys, bool withOverlap, TExprContext& ctx,
    TTypeAnnotationContext& typesCtx, const TKqpOptimizeContext& kqpCtx)
{
    TPredicateExtractorSettings settings;
    settings.MergeAdjacentPointRanges = false;
    settings.HaveNextValueCallable = true;
    settings.BuildLiteralRange = true;
    if (kqpCtx.QueryCtx->RuntimeParameterSizeLimitSatisfied && kqpCtx.QueryCtx->RuntimeParameterSizeLimit > 0) {
        settings.ExternalParameterMaxSize = kqpCtx.QueryCtx->RuntimeParameterSizeLimit;
    }
    auto extractor = MakePredicateRangeExtractor(settings);
    THashSet<TString> possibleKeys;
    YQL_ENSURE(main.SchemeNode);
    size_t groups = 1;
    if (extractor->Prepare(filter.Ptr(), *main.SchemeNode, possibleKeys, ctx, typesCtx)) {
        const auto range = extractor->BuildComputeNode(prefixKeys, ctx, typesCtx);
        if (range.PointPrefixLen >= prefixKeys.size() && range.ExpectedMaxRanges.Defined()) {
            groups = std::max<size_t>(1, *range.ExpectedMaxRanges);
        }
    }
    return GetKMeansTreeSearchTopSize(kqpCtx, withOverlap) * groups;
}

TExprBase ReadBoundedHnswRows(const TExprBase& parents, const TKqpTable& table,
    const TKikimrTableMetadataPtr& main, const TCoAtomList& columns,
    const TCoAtom& parent, const TKqpStreamLookupSettings& settings, TExprContext& ctx, TPositionHandle pos)
{
    const auto groups = Build<TDqPrecompute>(ctx, pos).Input(parents).Done();
    const auto byParent = ctx.Builder(pos)
        .Callable("ToDict")
            .Add(0, groups.Ptr())
            .Lambda(1).Param("group").Callable("Member").Arg(0, "group").Add(1, parent.Ptr()).Seal().Seal()
            .Lambda(2).Param("group").Arg("group").Seal()
            .List(3).Atom(0, "Hashed").Atom(1, "One").Seal()
        .Seal().Build();
    const auto row = ctx.NewArgument(pos, "group");
    const auto key = ctx.NewCallable(pos, "AsStruct", {
        ctx.NewList(pos, {parent.Ptr(), ctx.NewCallable(pos, "Member", {row, parent.Ptr()})})});
    auto read = ctx.NewCallable(pos, "Map", {
        groups.Ptr(), ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), TExprNode::TPtr(key))});
    VectorReadWithPushdown(ctx, pos, table, main, columns, settings, read);
    const auto postingRow = ctx.NewArgument(pos, "posting");
    const auto prefix = ctx.NewCallable(pos, "Unwrap", {ctx.NewCallable(pos, "Lookup", {
        byParent, ctx.NewCallable(pos, "Member", {postingRow, parent.Ptr()})})});
    return TExprBase(ctx.NewCallable(pos, "Map", {read,
        ctx.NewLambda(pos, ctx.NewArguments(pos, {postingRow}), ctx.NewList(pos, {prefix, postingRow}))}));
}

// Frozen prefixes and postings describe the same indexed rows. Retain the
// matched prefix through traversal, and resolve missing base rows before top-K.
TExprBase RewritePrefixedHnswWithStoredPrefix(const TReadMatch& match, const TCoFlatMap& flatMap,
    const TCoOptionalIf& conditional, const TCoTopBase& top, const TExprNode::TPtr& target,
    const TExprNode::TPtr& levelLambda,
    const TIndexDescription& index, const TKikimrTableDescription& main,
    const TKikimrTableDescription& level, const TKikimrTableDescription& posting,
    const TKikimrTableDescription& prefix, bool bounded, TExprContext& ctx,
    TTypeAnnotationContext& typesCtx, const TKqpOptimizeContext& kqpCtx)
{
    const auto pos = match.Pos();
    const auto& settings = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(
        index.SpecializedIndexDescription).GetSettings();
    const auto prefixColumns = BuildPrefixColumnsList(index, pos, ctx);
    const std::span<const TString> prefixKeys(index.KeyColumns.data(), index.KeyColumns.size() - 1);
    const THashSet<TStringBuf> prefixNames(prefixKeys.begin(), prefixKeys.end());
    const auto validation = target ? ValidateHnswTarget(index, top, target, ctx, pos) : top.Count();

    // Normalize both direct posting groups and level-tree roots to lookup keys.
    const auto parent = ctx.NewAtom(pos, NTableIndex::NKMeans::ParentColumn);
    const auto id = ctx.NewAtom(pos, NTableIndex::NKMeans::IdColumn);
    const auto row = ctx.NewArgument(pos, "prefixRow");
    const auto root = ctx.NewCallable(pos, "AddMember", {row, parent, ctx.NewCallable(pos, "Member", {row, id})});
    const auto predicate = ctx.ReplaceNode(conditional.Predicate().Ptr(), flatMap.Lambda().Args().Arg(0).Ref(), row);
    const auto prefixRead = target
        ? ReadHnswPrefix(match, prefix, main, prefixColumns, flatMap.Lambda(), validation, ctx, typesCtx, kqpCtx)
        : match.BuildRead(ctx, BuildTableMeta(*prefix.Metadata, pos, ctx), prefixColumns);
    const auto roots = TExprBase(ctx.NewCallable(pos, "FlatMap", {prefixRead.Ptr(),
        ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), ctx.NewCallable(pos, "OptionalIf", {predicate, root}))}));

    const TVector<TString> parentKey{TString(NTableIndex::NKMeans::ParentColumn)};
    const auto levelTable = BuildTableMeta(*level.Metadata, pos, ctx);
    const auto levelColumns = Build<TCoAtomList>(ctx, pos).Add(TCoAtom(id)).Done();
    const auto centroid = ctx.NewAtom(pos, NTableIndex::NKMeans::CentroidColumn);
    TKqpStreamLookupSettings levelLookup;
    TExprNode::TPtr levelLimit;
    if (bounded) {
        YQL_ENSURE(target && levelLambda);
        const auto levelTop = GetPrefixedVectorLevelTop(flatMap.Lambda(), main,
            TVector<TString>(prefixKeys.begin(), prefixKeys.end()), settings.overlap_clusters() > 1, ctx, typesCtx, kqpCtx);
        levelLimit = Build<TCoUint64>(ctx, pos).Literal().Build(ToString(levelTop)).Done().Ptr();
        levelLookup.Strategy = EStreamLookupStrategyType::LookupRows;
        levelLookup.VectorTopColumn = NTableIndex::NKMeans::CentroidColumn;
        levelLookup.VectorTopIndex = index.Name;
        levelLookup.VectorTopTarget = target;
        levelLookup.VectorTopLimit = levelLimit;
    }
    auto leaves = FilterLeafRows<TCoCmpLess>(roots, ctx, pos);
    for (ui32 depth = 0; depth < std::max<ui32>(1, settings.levels()); ++depth) {
        const auto remap = [&](const auto& group, const auto& child) {
            return ctx.NewCallable(pos, "AddMember", {
                ctx.NewCallable(pos, "RemoveMember", {group, parent}), parent,
                ctx.NewCallable(pos, "Member", {child, id})});
        };
        if (bounded) {
            const auto columns = Build<TCoAtomList>(ctx, pos).Add(TCoAtom(parent)).Add(TCoAtom(id)).Add(TCoAtom(centroid)).Done();
            const auto children = ReadBoundedHnswRows(leaves, levelTable, main.Metadata, columns,
                TCoAtom(parent), levelLookup, ctx, pos);
            const auto candidate = ctx.NewArgument(pos, "candidate");
            const auto candidateRow = ctx.NewCallable(pos, "Nth", {candidate, ctx.NewAtom(pos, "1")});
            const auto lambda = TCoLambda(levelLambda);
            const auto score = ctx.ReplaceNode(lambda.Body().Ptr(), lambda.Args().Arg(0).Ref(), candidateRow);
            const auto winners = ctx.NewCallable(pos, "Top", {
                children.Ptr(), levelLimit, top.SortDirections().Ptr(),
                ctx.NewLambda(pos, ctx.NewArguments(pos, {candidate}), TExprNode::TPtr(score))});
            const auto child = ctx.NewArgument(pos, "child");
            const auto group = ctx.NewCallable(pos, "Nth", {child, ctx.NewAtom(pos, "0")});
            const auto levelRow = ctx.NewCallable(pos, "Nth", {child, ctx.NewAtom(pos, "1")});
            leaves = TExprBase(ctx.NewCallable(pos, "Map", {winners,
                ctx.NewLambda(pos, ctx.NewArguments(pos, {child}), remap(group, levelRow))}));
        } else {
            const auto joined = LookupHnswRows(levelTable, parentKey, levelColumns, leaves, ctx, pos);
            leaves = MapMatchedHnswRows(joined, remap, ctx, pos);
        }
    }
    leaves = Build<TCoUnionAll>(ctx, pos)
        .Add(leaves)
        .Add(FilterLeafRows<TCoCmpGreaterOrEqual>(roots, ctx, pos))
        .Done();

    const auto projected = GetPrefixedVectorReadColumns(match, index, flatMap.Lambda(), conditional, ctx);
    const auto columns = MergeColumns(projected, main.Metadata->KeyColumnNames, ctx);
    TVector<TCoAtom> stored;
    TVector<TCoAtom> postingColumns;
    TVector<TCoAtom> missing;
    for (const auto& column : columns) {
        if (prefixNames.contains(column.Value())) {
            stored.push_back(column);
        } else if (posting.Metadata->Columns.contains(column.StringValue())) {
            stored.push_back(column);
            postingColumns.push_back(column);
        } else {
            missing.push_back(column);
        }
    }
    const auto postingTable = BuildTableMeta(*posting.Metadata, pos, ctx);
    const auto buildRow = [&](const auto& group, const auto& postingRow) {
        TExprNode::TListType members;
        for (const auto& column : stored) {
            members.push_back(ctx.NewList(pos, {column.Ptr(), ctx.NewCallable(pos, "Member", {
                prefixNames.contains(column.Value()) ? group : postingRow, column.Ptr()})}));
        }
        return ctx.NewCallable(pos, "AsStruct", std::move(members));
    };
    const auto readColumns = Build<TCoAtomList>(ctx, pos).Add(postingColumns).Done();
    TExprBase rows = [&]() -> TExprBase {
        if (bounded) {
            YQL_ENSURE(missing.empty());
            TKqpStreamLookupSettings lookup;
            lookup.Strategy = EStreamLookupStrategyType::LookupRows;
            lookup.VectorTopColumn = index.KeyColumns.back();
            lookup.VectorTopIndex = index.Name;
            lookup.VectorTopTarget = target;
            lookup.VectorTopLimit = validation.Ptr();
            lookup.VectorTopDistinct = settings.overlap_clusters() > 1;
            const auto parentColumn = TCoAtom(parent);
            const auto candidates = ReadBoundedHnswRows(leaves, postingTable, main.Metadata,
                MergeColumns(readColumns, parentKey, ctx), parentColumn, lookup, ctx, pos);
            const auto candidate = ctx.NewArgument(pos, "candidate");
            const auto group = ctx.NewCallable(pos, "Nth", {candidate, ctx.NewAtom(pos, "0")});
            const auto postingRow = ctx.NewCallable(pos, "Nth", {candidate, ctx.NewAtom(pos, "1")});
            return TExprBase(ctx.NewCallable(pos, "Map", {candidates.Ptr(),
                ctx.NewLambda(pos, ctx.NewArguments(pos, {candidate}), buildRow(group, postingRow))}));
        }
        // Each leaf ID belongs to one prefix and occurs once in the lookup stream.
        const auto joined = LookupHnswRows(postingTable, parentKey, readColumns, leaves, ctx, pos, /*uniqueKeys=*/true);
        return MapMatchedHnswRows(joined, buildRow, ctx, pos);
    }();
    if (settings.overlap_clusters() > 1) {
        rows = DeduplicateHnswPostings(rows, main, Build<TCoAtomList>(ctx, pos).Add(stored).Done(), ctx, pos);
    }
    if (!missing.empty()) {
        rows = LookupMissingHnswColumns(match.Table(), *main.Metadata, projected, missing, rows, ctx, pos);
    } else {
        rows = Build<TCoExtractMembers>(ctx, pos).Input(rows).Members(projected).Done();
    }
    TNodeOnNodeOwnedMap replaces;
    auto read = Build<TCoMap>(ctx, pos)
        .Input(rows)
        .Lambda(NewLambdaFrom(ctx, pos, replaces, flatMap.Lambda().Args().Ref(), conditional.Value()))
        .Done().Ptr();
    VectorTopMain(ctx, top, read);
    return TExprBase(read);
}

TExprBase DoRewriteTopSortOverPrefixedKMeansTree(
    const TReadMatch& match, const TCoFlatMap& flatMap, const TExprBase& lambdaArgs, const TExprBase& lambdaBody, const TCoTopBase& top,
    TExprContext& ctx, TTypeAnnotationContext& typesCtx, const TKqpOptimizeContext& kqpCtx,
    const TKikimrTableDescription& tableDesc, const TIndexDescription& indexDesc, const TKikimrTableMetadata& implTable)
{
    Y_ASSERT(TIndexDescription::IsVectorIndex(indexDesc.Type));
    Y_ASSERT(indexDesc.KeyColumns.size() > 1);
    const auto* levelTableDesc = &kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable.Name);
    const auto* postingTableDesc = &kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable.Next->Name);
    const auto* prefixTableDesc = &kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable.Next->Next->Name);
    YQL_ENSURE(!implTable.Next->Next->Next);
    YQL_ENSURE(levelTableDesc->Metadata->Name.EndsWith(NTableIndex::NKMeans::LevelTable));
    YQL_ENSURE(postingTableDesc->Metadata->Name.EndsWith(NTableIndex::NKMeans::PostingTable));
    YQL_ENSURE(prefixTableDesc->Metadata->Name.EndsWith(NTableIndex::NKMeans::PrefixTable));

    const auto pos = match.Pos();

    const auto levelTable = BuildTableMeta(*levelTableDesc->Metadata, pos, ctx);
    const auto postingTable = BuildTableMeta(*postingTableDesc->Metadata, pos, ctx);
    const auto prefixTable = BuildTableMeta(*prefixTableDesc->Metadata, pos, ctx);
    const auto mainTable = BuildTableMeta(*tableDesc.Metadata, pos, ctx);

    const auto levelColumns = BuildKeyColumnsList(pos, ctx,
        std::initializer_list<std::string_view>{
            NTableIndex::NKMeans::ParentColumn,
            NTableIndex::NKMeans::IdColumn,
            NTableIndex::NKMeans::CentroidColumn});
    const auto prefixColumns = BuildPrefixColumnsList(indexDesc, pos, ctx);
    const auto filter = flatMap.Lambda();
    const auto conditional = filter.Body().Cast<TCoOptionalIf>();
    const auto mainColumns = GetPrefixedVectorReadColumns(match, indexDesc, filter, conditional, ctx);
    TNodeOnNodeOwnedMap replaces;
    const auto prefixLambda = NewLambdaFrom(ctx, pos, replaces, filter.Args().Ref(),
        TExprBase(ctx.ChangeChild(conditional.Ref(), TCoOptionalIf::idx_Value, filter.Args().Arg(0).Ptr())));
    TExprNode::TPtr targetVector;
    const auto levelLambda = LevelLambdaFrom(indexDesc, ctx, pos, replaces, lambdaArgs, lambdaBody, targetVector);
    const bool hnsw = indexDesc.Type == TIndexDescription::EType::GlobalSyncHnsw;
    const auto validatedLimit = hnsw ? ValidateHnswTarget(indexDesc, top, targetVector, ctx, pos) : top.Count();

    TVector<TString> prefixKeys;
    for (size_t i = 0; i < indexDesc.KeyColumns.size() - 1; ++i) {
        prefixKeys.push_back(indexDesc.KeyColumns[i]);
    }

    auto read = hnsw ? ReadHnswPrefix(match, *prefixTableDesc, tableDesc, prefixColumns, filter, validatedLimit, ctx, typesCtx, kqpCtx).Ptr()
                     : match.BuildRead(ctx, prefixTable, prefixColumns).Ptr();

    read = Build<TCoFlatMap>(ctx, pos)
        .Input(read)
        .Lambda(prefixLambda)
    .Done().Ptr();

    read = Build<TDqPrecompute>(ctx, pos)
        .Input(read)
    .Done().Ptr();

    RemapIdToParent(ctx, pos, read);

    auto prefixLeafRows = FilterLeafRows<TCoCmpGreaterOrEqual>(TExprBase(read), ctx, pos);
    auto prefixRootRows = FilterLeafRows<TCoCmpLess>(TExprBase(read), ctx, pos);

    const auto& kmeansDesc = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(indexDesc.SpecializedIndexDescription);
    const bool withOverlap = kmeansDesc.settings().overlap_clusters() > 1;

    const auto levelTopTotal = GetPrefixedVectorLevelTop(filter, tableDesc, prefixKeys,
        withOverlap, ctx, typesCtx, kqpCtx);

    TKqpStreamLookupSettings firstLevelSettings;
    firstLevelSettings.Strategy = EStreamLookupStrategyType::LookupRows;
    firstLevelSettings.VectorTopColumn = NTableIndex::NKMeans::CentroidColumn;
    firstLevelSettings.VectorTopIndex = indexDesc.Name;
    firstLevelSettings.VectorTopTarget = targetVector;
    firstLevelSettings.VectorTopLimit = ctx.Builder(pos).Callable("Uint64").Atom(0, std::to_string(levelTopTotal), TNodeFlags::Default).Seal().Build();
    if (hnsw) {
        const auto zero = Build<TCoUint64>(ctx, pos).Literal().Build("0").Done();
        firstLevelSettings.VectorTopLimit = ctx.NewCallable(pos, "If", {
            ctx.NewCallable(pos, "!=", {validatedLimit.Ptr(), zero.Ptr()}),
            firstLevelSettings.VectorTopLimit, zero.Ptr()});
    }
    auto firstLevelSettingsNode = firstLevelSettings.BuildNode(ctx, pos);
    auto levelRows = Build<TKqlStreamLookupTable>(ctx, pos)
        .Table(levelTable)
        .LookupKeys(prefixRootRows)
        .Columns(levelColumns)
        .Settings(firstLevelSettingsNode)
        .Done().Ptr();

    {
        auto levelTopCount = ctx.Builder(pos)
            .Callable("Uint64")
            .Atom(0, std::to_string(levelTopTotal), TNodeFlags::Default)
            .Seal().Build();
        TKqpStreamLookupSettings levelSettings;
        levelSettings.Strategy = EStreamLookupStrategyType::LookupRows;
        auto levelSettingsNode = levelSettings.BuildNode(ctx, pos);
        VectorReadLevel(indexDesc, ctx, pos, levelLambda, top, levelTable, levelColumns, levelTopCount, levelSettingsNode, levelRows);
    }

    read = Build<TCoUnionAll>(ctx, pos)
        .Add(levelRows)
        .Add(prefixLeafRows)
        .Done().Ptr();

    TKqpStreamLookupSettings settings;
    settings.Strategy = EStreamLookupStrategyType::LookupRows;
    settings.VectorTopColumn = indexDesc.KeyColumns.back();
    settings.VectorTopIndex = indexDesc.Name;
    settings.VectorTopTarget = targetVector;
    settings.VectorTopLimit = validatedLimit.Ptr();
    settings.VectorTopDistinct = withOverlap;
    VectorReadMain(ctx, pos, postingTable, postingTableDesc->Metadata, mainTable, tableDesc.Metadata, mainColumns, settings, read);

    if (conditional.Value().Raw() != filter.Args().Arg(0).Raw()) {
        read = Build<TCoMap>(ctx, flatMap.Pos())
            .Input(read)
            .Lambda(NewLambdaFrom(ctx, pos, replaces, filter.Args().Ref(), conditional.Value()))
        .Done().Ptr();
    }

    VectorTopMain(ctx, top, read);
    return TExprBase{read};
}

// Rewrites the prefixed kmeans-tree vector search onto TKqlReadTableVectorIndex. The prefix
// table is read here, in the query plan, filtered by the original WHERE predicate (which
// references only prefix key columns) with full predicate pushdown; each matching group's
// __ydb_id is remapped to __ydb_parent and crossed with the target vector to form the actor's
// input rows {__target, __ydb_parent}, which the actor uses as the level-traversal roots.
TExprBase DoRewriteTopSortOverPrefixedKMeansTreeToVectorSearch(
    const TReadMatch& match, const TCoFlatMap& flatMap, const TExprBase& lambdaArgs, const TExprBase& lambdaBody, const TCoTopBase& top,
    TExprContext& ctx, const TKqpOptimizeContext& kqpCtx,
    const TIndexDescription& indexDesc, const TKikimrTableMetadata& implTable)
{
    YQL_ENSURE(TIndexDescription::IsVectorIndex(indexDesc.Type), "expected a distributed vector index");
    YQL_ENSURE(indexDesc.KeyColumns.size() > 1, "expected a prefixed vector index");

    const auto* prefixTableDesc = &kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable.Next->Next->Name);
    YQL_ENSURE(prefixTableDesc->Metadata->Name.EndsWith(NTableIndex::NKMeans::PrefixTable));

    const auto pos = match.Pos();
    const auto prefixTable = BuildTableMeta(*prefixTableDesc->Metadata, pos, ctx);

    // Prefix table read columns: prefix key columns + __ydb_id.
    const auto prefixColumns = BuildPrefixColumnsList(indexDesc, pos, ctx);

    // Extract the target (query) vector from the sort lambda.
    TNodeOnNodeOwnedMap replaces;
    TExprNode::TPtr targetVector;
    LevelLambdaFrom(indexDesc, ctx, pos, replaces, lambdaArgs, lambdaBody, targetVector);
    YQL_ENSURE(targetVector, "failed to extract the target vector from the sort lambda");

    // Read the prefix table, filtered by the original WHERE predicate, passing each
    // matching prefix row through (so __ydb_id stays available for the remap).
    auto prefixRead = match.BuildRead(ctx, prefixTable, prefixColumns).Ptr();

    auto optionalIf = flatMap.Lambda().Body().Cast<TCoOptionalIf>();
    auto prefixArg = Build<TCoArgument>(ctx, pos).Name("prefixRow").Done();
    TNodeOnNodeOwnedMap predReplaces;
    predReplaces[flatMap.Lambda().Args().Arg(0).Raw()] = prefixArg.Ptr();
    auto predicate = ctx.ReplaceNodes(optionalIf.Predicate().Ptr(), predReplaces);

    auto filtered = Build<TCoFlatMap>(ctx, pos)
        .Input(prefixRead)
        .Lambda()
            .Args({prefixArg})
            .Body<TCoOptionalIf>()
                .Predicate(TExprBase{predicate})
                .Value(prefixArg)
                .Build()
            .Build()
        .Done();

    // Build the actor's input rows: {__target: targetVector, __ydb_parent: __ydb_id}.
    // Stream prefix rows in the search snapshot.
    auto rowArg = Build<TCoArgument>(ctx, pos).Name("idRow").Done();
    TExprNode::TPtr prefixRows = Build<TCoMap>(ctx, pos)
        .Input(filtered)
        .Lambda()
            .Args({rowArg})
            .Body<TCoAsStruct>()
                .Add<TCoNameValueTuple>()
                    .Name().Build("__target")
                    .Value(TExprBase{targetVector})
                    .Build()
                .Add<TCoNameValueTuple>()
                    .Name().Build(NTableIndex::NKMeans::ParentColumn)
                    .Value<TCoMember>()
                        .Struct(rowArg)
                        .Name().Build(NTableIndex::NKMeans::IdColumn)
                        .Build()
                    .Build()
                .Build()
            .Build()
        .Done().Ptr();

    const auto filter = flatMap.Lambda();
    const auto columns = MergeColumns(GetPrefixedVectorReadColumns(match, indexDesc, filter, optionalIf, ctx),
        TVector<TString>{indexDesc.KeyColumns.back()}, ctx);
    const auto validatedLimit = indexDesc.Type == TIndexDescription::EType::GlobalSyncHnsw
        ? ValidateHnswTarget(indexDesc, top, targetVector, ctx, pos) : top.Count();

    const auto search = Build<TKqlReadTableVectorIndex>(ctx, pos)
        .Table(match.Table())
        .Index(ctx.NewAtom(pos, indexDesc.Name))
        .Columns(columns)
        .TopK(validatedLimit)
        .TargetVector(TExprBase{targetVector})
        .PrefixRows(TExprBase{prefixRows})
        .Done();
    auto read = BuildHnswSearchRead(search, indexDesc, kqpCtx, ctx).Ptr();

    // Reapply the original projection on the search result rows.
    if (optionalIf.Value().Raw() != filter.Args().Arg(0).Raw()) {
        read = Build<TCoMap>(ctx, flatMap.Pos())
            .Input(read)
            .Lambda(NewLambdaFrom(ctx, pos, replaces, filter.Args().Ref(), optionalIf.Value()))
        .Done().Ptr();
    }

    VectorTopMain(ctx, top, read);
    return TExprBase{read};
}

} // anonymous namespace

TExprBase KqpRewriteIndexRead(const TExprBase& node, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx) {
    if (auto indexRead = TReadMatch::MatchIndexedRead(node, kqpCtx)) {

        const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, indexRead.Table().Path());
        const auto indexName = indexRead.Index().Value();
        auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(indexName);
        // TODO(mbkkt) instead of ensure should be warning and main table read?
        YQL_ENSURE(!TIndexDescription::IsVectorIndex(indexDesc->Type),
            "index read doesn't support vector index: " << indexName);

        return DoRewriteIndexRead(indexRead, ctx, tableDesc, implTable, {});
    }

    return node;
}

TExprBase KqpRewriteStreamLookupIndex(const TExprBase& node, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx) {
    if (!node.Maybe<TKqlStreamLookupIndex>()) {
        return node;
    }

    auto streamLookupIndex = node.Maybe<TKqlStreamLookupIndex>().Cast();
    auto settings = TKqpStreamLookupSettings::Parse(streamLookupIndex);

    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, streamLookupIndex.Table().Path());
    const auto indexName = streamLookupIndex.Index().Value();
    auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(indexName);
    // TODO(mbkkt) instead of ensure should be warning and main table lookup?
    YQL_ENSURE(!TIndexDescription::IsVectorIndex(indexDesc->Type),
        "stream lookup doesn't support vector index: " << indexName);

    const bool isCovered = CheckIndexCovering(streamLookupIndex.Columns(), implTable);
    if (isCovered) {
        return Build<TKqlStreamLookupTable>(ctx, node.Pos())
            .Table(BuildTableMeta(*implTable, node.Pos(), ctx))
            .LookupKeys(streamLookupIndex.LookupKeys())
            .Columns(streamLookupIndex.Columns())
            .Settings(streamLookupIndex.Settings())
            .Done();
    }

    auto keyColumnsList = BuildKeyColumnsList(tableDesc, streamLookupIndex.Pos(), ctx);

    TExprBase lookupIndexTable = Build<TKqlStreamLookupTable>(ctx, node.Pos())
        .Table(BuildTableMeta(*implTable, node.Pos(), ctx))
        .LookupKeys(streamLookupIndex.LookupKeys())
        .Columns(keyColumnsList)
        .Settings(streamLookupIndex.Settings())
        .Done();

    // We should allow lookup by null keys here,
    // because main table pk can contain nulls and we don't want to lose these rows
    settings.AllowNullKeysPrefixSize = keyColumnsList.Size();
    return Build<TKqlStreamLookupTable>(ctx, node.Pos())
        .Table(streamLookupIndex.Table())
        .LookupKeys(lookupIndexTable)
        .Columns(streamLookupIndex.Columns())
        .Settings(settings.BuildNode(ctx, node.Pos()))
        .Done();
}

/// Can push flat map node to read from table using only columns available in table description
bool CanPushFlatMap(const TCoFlatMapBase& flatMap, const TKikimrTableDescription& tableDesc, const TParentsMap& parentsMap, TVector<TString> & extraColumns, bool& residual) {
    auto flatMapLambda = flatMap.Lambda();
    if (!flatMapLambda.Body().Maybe<TCoOptionalIf>() && !flatMapLambda.Body().Maybe<TCoListIf>()) {
        return false;
    }

    const auto & flatMapLambdaArgument = flatMapLambda.Args().Arg(0).Ref();
    auto flatMapLambdaConditional = flatMapLambda.Body().Cast<TCoConditionalValueBase>();

    TSet<TString> lambdaSubset;
    if (!HaveFieldsSubset(flatMapLambdaConditional.Predicate().Ptr(), flatMapLambdaArgument, lambdaSubset, parentsMap)) {
        return false;
    }

    for (auto & lambdaColumn : lambdaSubset) {
        auto columnType = tableDesc.GetColumnType(lambdaColumn);
        if (!columnType)
            return false;
    }

    if (flatMapLambdaConditional.Value().Raw() != flatMapLambda.Args().Arg(0).Raw()) {
        // doesn't support residial values
        if (!residual) {
            return false;
        }

        if (flatMapLambda.Body().Maybe<TCoListIf>()) {
            return false;
        }

    } else {
        residual = false;
    }

    extraColumns.insert(extraColumns.end(), lambdaSubset.begin(), lambdaSubset.end());
    return true;
}

// Check that the key selector doesn't include any columns from the applyColumns or other
// complex expressions
bool KeySelectorAllMembers(const TCoLambda& lambda, const TSet<TString> & applyColumns) {
    if (auto body = lambda.Body().Maybe<TCoMember>()) {
        auto attrRef = body.Cast().Name().StringValue();
        if (applyColumns.contains(attrRef)){
            return false;
        }
    }
    else if (auto body = lambda.Body().Maybe<TExprList>()) {
        for (auto item : body.Cast()) {
            if (auto member = item.Maybe<TCoMember>()) {
                auto attrRef = member.Cast().Name().StringValue();
                if (applyColumns.contains(attrRef)) {
                    return false;
                }
            }
            else {
                return false;
            }
        }
    }
    else {
        return false;
    }
    return true;
}

// Construct a new lambda with renamed attributes based on the mapping
// If we see a complex expression in the key selector, we just pass it on into
// the new lambda
TCoLambda RenameKeySelector(const TCoLambda& lambda, TExprContext& ctx, const THashMap<TString,TString>& map) {
    // If its single member lambda body
    if (lambda.Body().Maybe<TCoMember>()) {
        auto attrRef = lambda.Body().Cast<TCoMember>().Name().StringValue();
        auto mapped = map.Value(attrRef,attrRef);

        return Build<TCoLambda>(ctx, lambda.Pos())
                .Args({"argument"})
                .Body<TCoMember>()
                    .Struct("argument")
                    .Name().Build(mapped)
                    .Build()
                .Done();
    }
    // Else its a list of members lambda body
    else {
        TCoArgument arg = Build<TCoArgument>(ctx, lambda.Pos())
            .Name("Arg")
            .Done();

        TVector<TExprBase> members;

        for (auto item : lambda.Body().Cast<TExprList>()) {
            auto attrRef = item.Cast<TCoMember>().Name().StringValue();
            auto mapped = map.Value(attrRef,attrRef);

            auto member = Build<TCoMember>(ctx, lambda.Pos())
                .Struct(arg)
                .Name().Build(mapped)
                .Done();
            members.push_back(member);
        }

        return Build<TCoLambda>(ctx, lambda.Pos())
                .Args({arg})
                .Body<TExprList>()
                    .Add(members)
                    .Build()
                .Done();
    }
}


// If we have a top-sort over flatmap, we can push it throught is, so that the
// RewriteTopSortOverIndexRead rule can fire next. If the flatmap renames some of the sort
// attributes, we need to use the original names in the top-sort. When pushing TopSort below
// FlatMap, we change FlatMap to OrderedFlatMap to preserve the order of its input.
TExprBase KqpRewriteTopSortOverFlatMap(const TExprBase& node, TExprContext& ctx) {

    // Check that we have a top-sort and a flat-map directly below it
    if(!node.Maybe<TCoTopBase>()) {
        return node;
    }

    const auto topBase = node.Maybe<TCoTopBase>().Cast();

    if (!topBase.Input().Maybe<TCoFlatMap>()) {
        return node;
    }

    auto flatMap = topBase.Input().Maybe<TCoFlatMap>().Cast();

    // Check that the flat-map is a rename or apply and compute the mapping
    // Also compute the apply mapping, if we have a key selector that mentions
    // apply columns, we cannot push the TopSort
    TExprNode::TPtr structNode;
    THashMap<TString, TString> renameMap;
    TSet<TString> applyColumns;
    if (!IsRenameOrApplyFlatMapWithMapping(flatMap, structNode, renameMap, applyColumns)) {
        return node;
    }

    // Check that the key selector doesn't contain apply columns or expressions
    if (!KeySelectorAllMembers(topBase.KeySelectorLambda(), applyColumns)) {
        return node;
    }

    // Rename the attributes in sort key selector of the sort
    TCoLambda newKeySelector = RenameKeySelector(topBase.KeySelectorLambda(), ctx, renameMap);

    // Swap top sort and rename operators
    auto flatMapInput = Build<TCoTopBase>(ctx, node.Pos())
        .CallableName(node.Ref().Content())
        .Input(flatMap.Input())
        .KeySelectorLambda(newKeySelector)
        .SortDirections(topBase.SortDirections())
        .Count(topBase.Count())
        .Done();

    return Build<TCoOrderedFlatMap>(ctx, node.Pos())
        .Input(flatMapInput)
        .Lambda(ctx.DeepCopyLambda(flatMap.Lambda().Ref()))
        .Done();
}

namespace {

const TDataExprType* ParameterDataType(const TExprBase& exprBase) {
    const auto parameter = exprBase.Maybe<TCoParameter>();
    if (!parameter) {
        return nullptr;
    }

    const auto type = parameter.Cast().Ref().GetTypeAnn();
    if (!type || type->GetKind() != ETypeAnnotationKind::Data) {
        return nullptr;
    }

    return type->Cast<TDataExprType>();
}

bool StringOrAtomOrParameter(const TExprBase& exprBase) {
    auto expr = exprBase.Maybe<TCoJust>() ? exprBase.Maybe<TCoJust>().Cast().Input() : exprBase;
    if (expr.Maybe<TCoString>() || expr.Maybe<TCoUtf8>() || expr.Maybe<TCoAtom>()) {
        return true;
    }

    const auto* type = ParameterDataType(expr);
    return type && (type->GetSlot() == EDataSlot::String || type->GetSlot() == EDataSlot::Utf8);
}

bool FulltextQueryExpression(const TExprBase& exprBase) {
    auto expr = exprBase.Maybe<TCoJust>() ? exprBase.Cast<TCoJust>().Input() : exprBase;
    const auto type = expr.Ref().GetTypeAnn();
    if (!type || type->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    const auto slot = type->Cast<TDataExprType>()->GetSlot();
    return (slot == EDataSlot::String || slot == EDataSlot::Utf8)
        && !expr.Ref().HasSideEffects()
        && IsKqpCompletePureExpr(expr)
        && !FindNode(expr.Ptr(), [](const auto& node) {
            return TCoNonDeterministicBase::Match(node.Get()) && !IsQueryBoundNonDeterministic(*node);
        });
}

bool FloatingPointOrParameter(const TExprBase& exprBase) {
    auto unwrapped = exprBase.Maybe<TCoJust>() ? exprBase.Maybe<TCoJust>().Cast().Input() : exprBase;
    if (unwrapped.Maybe<TCoDouble>() || unwrapped.Maybe<TCoFloat>()) {
        return true;
    }

    const auto* type = ParameterDataType(unwrapped);
    return type && (type->GetSlot() == EDataSlot::Double || type->GetSlot() == EDataSlot::Float);
}

TExprNode::TPtr BuildRegexPostfilter(TExprContext& ctx, TPositionHandle pos, TExprNode::TPtr pattern, TExprNode::TPtr text) {
    auto config = ctx.NewList(pos, {pattern, ctx.NewCallable(pos, "Null", {})});
    auto grep = ctx.NewCallable(pos, "Udf", {ctx.NewAtom(pos, "Re2.Grep"), config});
    return ctx.NewCallable(pos, "Apply", {grep, text});
}

TExprNode::TPtr BuildWildcardPostfilter(TExprContext& ctx, TPositionHandle pos, TExprNode::TPtr pattern,
    TExprNode::TPtr column)
{
    auto patternExpr = ctx.Builder(pos)
        .Callable("Apply")
            .Callable(0, "Udf")
                .Atom(0, "Re2.PatternFromLike")
            .Seal()
            .Add(1, pattern)
        .Seal()
        .Build();

    auto optionsExpr = ctx.Builder(pos)
        .Callable("NamedApply")
            .Callable(0, "Udf")
                .Atom(0, "Re2.Options")
            .Seal()
            .List(1)
            .Seal()
            .Callable(2, "AsStruct")
                .List(0)
                    .Atom(0, "CaseSensitive")
                    .Callable(1, "Bool")
                        .Atom(0, "false", TNodeFlags::Default)
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
    .Build();

    auto result = ctx.Builder(pos)
        .Callable("Apply")
            .Callable(0, "AssumeStrict")
                .Callable(0, "Udf")
                    .Atom(0, "Re2.Match")
                    .List(1)
                        .Add(0, patternExpr)
                        .Add(1, optionsExpr)
                    .Seal()
                .Seal()
            .Seal()
            .Add(1, column)
        .Seal()
    .Build();

    return result;
}

} // anonymous namespace

struct TFulltextMatchContext {
    TString Column;
    const Ydb::Table::FulltextIndexSettings::Analyzers* Analyzers = nullptr;
    const TExprNode* Row = nullptr;
    bool EnableRegex = false;
    TVector<TString> PrefixColumns;
    TVector<std::pair<TString, TExprNode::TPtr>> PrefixValues;

    bool HasNgrams() const {
        return Analyzers->use_filter_ngram() || Analyzers->use_filter_edge_ngram();
    }
};

struct TFulltextQuery {
    TExprNode::TPtr Node;
    TExprNode::TPtr Column;
    TExprNode::TPtr Text;
    TExprNode::TPtr Query;
    TExprNode::TPtr NamedOptions;
    std::optional<char> Escape;
    TStringBuf PatternMode;
    // Regex can use a String index when the matched text passes through a cast to Utf8.
    bool ValidatesUtf8 = false;
    TExprNode::TPtr RegexGrep;

    bool IsScoreQuery() const {
        return Node->Content() == "FulltextScore";
    }

    bool IsMatchQuery() const {
        return Node->Content() == "FulltextMatch";
    }

    ui32 Priority() const {
        if (PatternMode == "REGEX" || (!IsMatchQuery() && !IsScoreQuery())) {
            return 0;
        }
        return PatternMode.empty() ? 2 : 1;
    }

    TStringBuf RegexScanReason(bool binaryColumn) const {
        if (PatternMode != "REGEX") {
            return {};
        }
        if (binaryColumn && !ValidatesUtf8) {
            return "fallback because String values can contain invalid UTF-8 without index postings";
        }
        if (FindNode(Node, [](const auto& node) {
            return node->IsCallable("Unwrap") && !IsKqpCompletePureExpr(TExprBase(node));
        })) {
            return "fallback to preserve Unwrap errors on NULL values";
        }
        return {};
    }

    std::optional<TString> GetModeIfAny() const {
        if (!NamedOptions)
            return TString();

        for(auto& child : NamedOptions->Children()) {
            auto arg = TExprBase(child).Cast<TCoNameValueTuple>();
            if (arg.Name().StringValue() == "Mode") {
                const auto literal = arg.Value().Cast();
                TString value;
                if (!ExtractLiteral(literal.Ptr(), value)) {
                    return std::nullopt;
                }
                value.to_lower();
                // Existing modes accept a plain String literal.
                if (value != "regex" && !literal.Maybe<TCoString>()) {
                    return std::nullopt;
                }
                return value;
            }
        }

        return TString();
    }

    TStringBuf RegexModeError(const TFulltextMatchContext& context) const {
        if (PatternMode == "REGEX" && NamedOptions) {
            if (IsScoreQuery()) {
                return " FulltextScore does not support Regex mode.";
            }
            if (!context.EnableRegex) {
                return " FulltextMatch Regex mode is disabled.";
            }
            if (!context.HasNgrams()) {
                return " FulltextMatch Regex mode requires an n-gram index.";
            }
            if (NamedOptions->ChildrenSize() != 1) {
                return " FulltextMatch Regex mode accepts no other named options.";
            }
        }
        return {};
    }

    bool IsValid(const TFulltextMatchContext* matchContext = nullptr) const {
        if (!Node || !Column || !Query || !FulltextQueryExpression(TExprBase(Query))) {
            return false;
        }

        const auto member = TExprBase(Column).Maybe<TCoMember>();
        if (!member) {
            return false;
        }
        if (matchContext && (member.Cast().Name().Value() != matchContext->Column ||
            member.Cast().Struct().Raw() != matchContext->Row ||
            (PatternMode == "ILIKE" && !matchContext->Analyzers->use_filter_lowercase())))
        {
            return false;
        }

        if (!NamedOptions) {
            return true;
        }

        for(auto& arg : NamedOptions->Children()) {
            auto nameValueTuple = TExprBase(arg).Cast<TCoNameValueTuple>();
            TExprBase value = TExprBase(nameValueTuple.Value().Cast().Ptr());
            TString name = nameValueTuple.Name().StringValue();
            if (name == TKqpReadTableFullTextIndexSettings::BFactorSettingName && !FloatingPointOrParameter(value)) {
                return false;
            }

            if (name == TKqpReadTableFullTextIndexSettings::K1FactorSettingName  && !FloatingPointOrParameter(value)) {
                return false;
            }

            if (name == TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName && !StringOrAtomOrParameter(value)) {
                return false;
            }

            if (name == TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName && !StringOrAtomOrParameter(value)) {
                return false;
            }
        }

        return true;
    };

    operator bool() const {
        return Node != nullptr;
    }

    static TFulltextQuery Match(TExprNode::TPtr node, TExprContext& ctx,
        const TFulltextMatchContext* matchContext = nullptr)
    {
        TFulltextQuery query;
        if (node->Content() == "FulltextMatch" || node->Content() == "FulltextScore") {
            if (!EnsureArgsCount(*node, 2, ctx)) {
                return {};
            }

            TExprNode::TPtr posArgs = node;
            TExprNode::TPtr namedArg;
            if (node->Head().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Tuple) {
                posArgs = node->Child(0);
                namedArg = node->Child(1);
            }
            query = TFulltextQuery{.Node=node, .Column=posArgs->HeadPtr(), .Text=posArgs->HeadPtr(),
                .Query=posArgs->Child(1), .NamedOptions=namedArg};
        } else if (const auto like = TryParseLikeExpression(node)) {
            query = TFulltextQuery{.Node=node, .Column=like->Column, .Query=like->Pattern,
                .Escape=like->Escape, .PatternMode=like->CaseSensitive ? "LIKE" : "ILIKE"};
        } else if (node->Content() == "StartsWith") {
            query = TFulltextQuery{.Node=node, .Column=node->HeadPtr(), .Query=node->TailPtr(), .PatternMode="STARTS_WITH"};
        } else if (node->Content() == "EndsWith") {
            query = TFulltextQuery{.Node=node, .Column=node->HeadPtr(), .Query=node->TailPtr(), .PatternMode="ENDS_WITH"};
        } else if (node->Content() == "StringContains") {
            query = TFulltextQuery{.Node=node, .Column=node->HeadPtr(), .Query=node->TailPtr(), .PatternMode="CONTAINS"};
        } else if (node->Content() == "==") {
            query = TFulltextQuery{.Node=node, .Column=node->HeadPtr(), .Query=node->TailPtr(), .PatternMode="EXACT"};
        } else if (matchContext && matchContext->EnableRegex) {
            const auto regex = TryParseRegexExpression(node);
            if (!regex) {
                return {};
            }
            query = TFulltextQuery{.Node=node, .Column=regex->Column, .Query=regex->Pattern,
                .PatternMode="REGEX", .ValidatesUtf8=regex->ValidatesUtf8, .RegexGrep=regex->Grep};
        } else {
            return {};
        }

        query.Column = MemberColumn(query.Column, &query.ValidatesUtf8);
        if (query.NamedOptions && matchContext) {
            auto mode = query.GetModeIfAny();
            if (!mode) {
                return query.IsMatchQuery() && matchContext->HasNgrams() ? TFulltextQuery{} : query;
            }
            if (*mode == "regex") {
                query.PatternMode = "REGEX";
                if (query.IsMatchQuery()) {
                    query.RegexGrep = node;
                }
            } else if (*mode == "wildcard" && query.IsMatchQuery() && matchContext->HasNgrams()) {
                query.PatternMode = matchContext->Analyzers->use_filter_lowercase() ? "ILIKE" : "LIKE";
            }
        }
        return query;
    }
};

TVector<TCoNameValueTuple> BuildFulltextNamedSettings(const TExprNode::TPtr& namedOptions, TExprContext& ctx, TPositionHandle pos) {
    TVector<TCoNameValueTuple> settings;
    if (!namedOptions) {
        return settings;
    }

    settings.reserve(namedOptions->ChildrenSize());
    for (const auto& arg : namedOptions->Children()) {
        const auto nameValueTuple = TExprBase(arg).Cast<TCoNameValueTuple>();
        const TExprBase value = nameValueTuple.Value().Cast();
        settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name<TCoAtom>()
                .Value(nameValueTuple.Name().StringValue())
                .Build()
            .Value(value)
            .Done());
    }

    return settings;
}

struct TFullTextApplyParseResult {
    TExprNode::TPtr BFactor;
    TExprNode::TPtr K1Factor;
    TExprNode::TPtr DefaultOperator;
    TExprNode::TPtr MinimumShouldMatch;
    TExprNode::TPtr ScoreRestriction;

    TNodeOnNodeOwnedMap Replaces;
    std::vector<TFulltextQuery> Queries;
    // Equality bindings for the index prefix columns: (column name, value expr).
    TVector<std::pair<TString, TExprNode::TPtr>> PrefixColumns;

    ui64 FulltextMatch = 0;
    ui64 FulltextScore = 0;

    bool IsScoreApply = false;
    bool HasErrors = false;

    TFullTextApplyParseResult()
    {}

    TVector<TCoNameValueTuple> Settings(TExprContext& ctx, TPositionHandle pos) {
        auto settings = BuildFulltextNamedSettings(Queries[0].NamedOptions, ctx, pos);

        for (const auto& [colName, value] : PrefixColumns) {
            settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
                .Name<TCoAtom>()
                    .Value(TKqpReadTableFullTextIndexSettings::PrefixColumnSettingName)
                    .Build()
                .Value<TExprList>()
                    .Add<TCoAtom>().Value(colName).Build()
                    .Add(TExprBase(value))
                .Build()
                .Done());
        }

        return settings;
    }
};

TExprNode::TPtr FindScoreOrScoreOverMemberOfStruct(const TExprNode::TPtr& node) {
    if (node->IsCallable("FulltextScore")) {
        return node;
    }

    if (node->IsCallable("Member") && node->Head().IsCallable("AsStruct")) {
        const auto field = GetSetting(node->Head(), node->Tail().Content());
        if (field && field->Tail().IsCallable("FulltextScore")) {
            return field->TailPtr();
        }
    }

    return nullptr;
}

void VisitExprSkipOptionalIfValue(const TExprNode::TPtr& node, const TExprVisitPtrFunc& preFunc,
     TNodeSet& visitedNodes, TExprNode::TPtr& scoreRestriction)
{
    if (!visitedNodes.emplace(node.Get()).second) {
        return;
    }

    if (!preFunc || preFunc(node)) {
        if (node->Content() == "OptionalIf") {
            auto optionalIf = TExprBase(node).Maybe<TCoOptionalIf>().Cast();
            VisitExprSkipOptionalIfValue(optionalIf.Predicate().Ptr(), preFunc, visitedNodes, scoreRestriction);
            return;
        }

        if (node->Content() == "AsStruct") {
            auto asStruct = TExprBase(node).Maybe<TCoAsStruct>().Cast();
            for (auto child : asStruct) {
                VisitExprSkipOptionalIfValue(child.Item(1).Ptr(), preFunc, visitedNodes, scoreRestriction);
            }
            return;
        }

        if (node->Content() == ">" || node->Content() == "<") {
            auto compare = TExprBase(node).Maybe<TCoCompare>().Cast();
            if (compare.Left().Maybe<TCoIntegralCtor>() && compare.Left().Cast<TCoIntegralCtor>().Literal().Value() == "0" && node->Content() == "<") {
                auto score = FindScoreOrScoreOverMemberOfStruct(compare.Right().Ptr());
                if (score) {
                    scoreRestriction = node;
                    VisitExprSkipOptionalIfValue(score, preFunc, visitedNodes, scoreRestriction);
                }
            }

            if (compare.Right().Maybe<TCoIntegralCtor>() && compare.Right().Cast<TCoIntegralCtor>().Literal().Value() == "0" && node->Content() == ">") {
                auto score = FindScoreOrScoreOverMemberOfStruct(compare.Left().Ptr());
                if (score) {
                    scoreRestriction = node;
                    VisitExprSkipOptionalIfValue(score, preFunc, visitedNodes, scoreRestriction);
                }
            }

            return;
        }

        for (const auto& child : node->Children()) {
            VisitExprSkipOptionalIfValue(child, preFunc, visitedNodes, scoreRestriction);
        }
    }
}

bool IsStructParameterMember(const TExprBase& value) {
    const auto member = value.Maybe<TCoMember>();
    if (!member) {
        return false;
    }
    const auto parameter = member.Cast().Struct().Maybe<TCoParameter>();
    if (!parameter) {
        return false;
    }
    const auto parameterType = parameter.Cast().Ref().GetTypeAnn();
    return parameterType && parameterType->GetKind() == ETypeAnnotationKind::Struct;
}

// Extract an equality binding for a prefix column from an `==` node: one side must be
// Member(row, prefixCol), the other a parameter, a member of a struct parameter, or a literal.
void TryExtractPrefixValuesImpl(const TExprNode::TPtr& expr, const THashSet<TString>& prefixColumnsSet,
    TVector<std::pair<TString, TExprNode::TPtr>>& prefixValues, const TExprNode* expectedRow)
{
    if (prefixColumnsSet.empty()) {
        return;
    }
    auto eq = TExprBase(expr).Maybe<TCoCmpEqual>();
    if (!eq) {
        return;
    }
    auto trySide = [&](TExprBase member, TExprBase value) {
        auto m = member.Maybe<TCoMember>();
        if (!m) {
            return false;
        }

        if (expectedRow && m.Cast().Struct().Raw() != expectedRow) {
            return false;
        }

        TString col = m.Cast().Name().StringValue();
        if (!prefixColumnsSet.contains(col)) {
            return false;
        }

        auto inner = value.Maybe<TCoJust>() ? value.Cast<TCoJust>().Input() : value;
        const bool isStructParameterMember = expectedRow && IsStructParameterMember(inner);

        if (!inner.Maybe<TCoParameter>() && !inner.Maybe<TCoDataCtor>() && !isStructParameterMember) {
            return false;
        }
        if (AnyOf(prefixValues, [&](const auto& p) { return p.first == col; })) {
            return true; // already captured
        }
        prefixValues.emplace_back(col, value.Ptr());
        return true;
    };
    if (!trySide(eq.Cast().Left(), eq.Cast().Right())) {
        trySide(eq.Cast().Right(), eq.Cast().Left());
    }
}

void TryExtractPrefixValues(const TExprNode::TPtr& expr, const THashSet<TString>& prefixColumnsSet,
    TVector<std::pair<TString, TExprNode::TPtr>>& prefixValues, const TExprNode* expectedRow)
{
    TryExtractPrefixValuesImpl(expr, prefixColumnsSet, prefixValues, expectedRow);
}

TFullTextApplyParseResult FindMatchingApply(const TExprBase& node, TExprContext& ctx, std::string_view indexName,
    const TFulltextMatchContext& matchContext)
{
    TFullTextApplyParseResult result;
    result.PrefixColumns = matchContext.PrefixValues;
    const THashSet<TString> prefixColumnsSet{matchContext.PrefixColumns.begin(), matchContext.PrefixColumns.end()};
    static const THashSet<TString> AllowedFulltextExprs = {
        "And",
        "Member",
        "OptionalIf",
        "Just",
        "AsStruct",
        ">",
        "<",
    };

    TNodeSet visitedNodes;
    THashMap<const TExprNode*, TFulltextQuery> matchedQueries;
    auto matchQuery = [&](const TExprNode::TPtr& expr) -> const TFulltextQuery* {
        auto [it, inserted] = matchedQueries.try_emplace(expr.Get());
        if (inserted) {
            auto match = TFulltextQuery::Match(expr, ctx, &matchContext);
            if (match.IsValid(&matchContext)) {
                it->second = std::move(match);
            }
        }
        return it->second ? &it->second : nullptr;
    };

    bool hasRegex = false;
    ui64 regexMatches = 0;
    TStringBuf explain;
    VisitExpr(node.Ptr(), [&] (const TExprNode::TPtr& expr) {
        if (const auto* match = matchQuery(expr)) {
            if (explain.empty()) {
                explain = match->RegexModeError(matchContext);
            }
            if (match->PatternMode == "REGEX" && matchContext.HasNgrams()) {
                hasRegex = true;
                if (match->IsMatchQuery()) {
                    ++regexMatches;
                    result.Replaces.emplace(expr.Get(), BuildRegexPostfilter(ctx, node.Pos(), match->Query, match->Text));
                }
            }
            if (match->IsScoreQuery()) {
                result.FulltextScore++;
            } else if (match->IsMatchQuery()) {
                result.FulltextMatch++;
            }
            return false;
        }

        return true;
    });

    bool regexWithoutNgrams = false;
    auto collectMatch = [&](const TExprNode::TPtr& expr) {
        TryExtractPrefixValues(expr, prefixColumnsSet, result.PrefixColumns, matchContext.Row);

        if (const auto* match = matchQuery(expr)) {
            if (match->PatternMode == "REGEX" && !match->NamedOptions && !matchContext.HasNgrams()) {
                // Another conjunct can drive the read while the SQL regex remains a row filter.
                regexWithoutNgrams = true;
                return false;
            }
            if (match->IsScoreQuery()) {
                auto newMember = Build<TCoMember>(ctx, match->Query->Pos())
                    .Name().Build(NTableIndex::NFulltext::FullTextRelevanceColumn)
                        .Struct(TExprBase(match->Column).Cast<TCoMember>().Struct())
                    .Done();
                result.Replaces.emplace(match->Node.Get(), newMember.Ptr());
                result.IsScoreApply = true;
            }

            if (match->IsMatchQuery() && match->PatternMode != "REGEX") {
                if (!match->PatternMode.empty()) {
                    auto postfilter = BuildWildcardPostfilter(ctx, node.Pos(), match->Query, match->Column);
                    result.Replaces.emplace(match->Node.Get(), postfilter);
                } else {
                    auto newMember = Build<TCoBool>(ctx, node.Pos()).Literal().Build("true").Done();
                    result.Replaces.emplace(match->Node.Get(), newMember.Ptr());
                }
            }

            result.Queries.push_back(*match);
            return false;
        }

        return (hasRegex ? expr->IsCallable({"And", "Just", ">", "<"}) : AllowedFulltextExprs.contains(expr->Content()))
            || (expr->IsCallable("Coalesce") && expr->ChildrenSize() == 2 && IsFalseBool(expr->Tail()));
    };
    // Only required filter predicates may restrict a regex read. Projections still run on each row.
    if (!hasRegex || IsPredicateFlatMap(node.Ref())) {
        VisitExprSkipOptionalIfValue(hasRegex ? node.Ref().HeadPtr() : node.Ptr(), collectMatch, visitedNodes, result.ScoreRestriction);
    }

    bool scoreRestrictionFound = result.ScoreRestriction != nullptr;
    if (!result.IsScoreApply) {
        scoreRestrictionFound = true;
    }

    if (result.ScoreRestriction) {
        auto newMember = Build<TCoBool>(ctx, node.Pos()).Literal().Build("true").Done().Ptr();
        result.Replaces.emplace(result.ScoreRestriction.Get(), newMember);
    }

    ui64 ordinaryMatches = 0;
    bool hasNamedMatchOptions = false;
    for (const auto& query : result.Queries) {
        if (query.IsMatchQuery() && query.Priority() == 2) {
            ++ordinaryMatches;
            hasNamedMatchOptions |= query.NamedOptions && query.NamedOptions->ChildrenSize() != 0;
        }
    }

    if (!explain.empty()) {
        result.HasErrors = true;
    } else if (result.FulltextScore >= 1 && result.FulltextMatch >= 1) {
        result.HasErrors = true;
        explain = " Multiple fulltext predicates in a single read are not supported.";
    } else if (result.FulltextScore > 1) {
        result.HasErrors = true;
        explain = " Multiple fulltext score predicates in a single read are not supported.";
    } else if (ordinaryMatches > 1 && hasNamedMatchOptions) {
        result.HasErrors = true;
        explain = " Multiple fulltext match predicates with named options are not supported.";
    } else if (ordinaryMatches > 1 && matchContext.Analyzers->tokenizer() == Ydb::Table::FulltextIndexSettings::KEYWORD) {
        result.HasErrors = true;
        explain = " Multiple fulltext match predicates with the keyword tokenizer are not supported.";
    } else if (result.Queries.empty() && (!hasRegex || result.FulltextMatch != regexMatches || result.FulltextScore)) {
        result.HasErrors = true;
        explain = regexWithoutNgrams ? " Regex index search requires an n-gram index."
            : " FulltextMatch/FulltextScore node is not reachable by conjunctions.";
    } else if (result.FulltextScore > 0 && !scoreRestrictionFound) {
        result.HasErrors = true;
        explain = " Score restriction is not found in the predicate. It's required to put FulltextScore() > 0 constraint in the where clause.";
    } else if (result.PrefixColumns.size() < prefixColumnsSet.size()) {
        result.HasErrors = true;
        explain = " Prefixed fulltext index requires an equality predicate (column = <value>) on every prefix column.";
    }

    if (result.HasErrors) {
        auto message = TStringBuilder{} << "Unsupported index access, index name: " << indexName << ". " << explain;
        TIssue baseIssue{ctx.GetPosition(node.Pos()), message};
        SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_BAD_REQUEST, baseIssue);

        TIssue subIssue{ctx.GetPosition(node.Pos()), TStringBuilder{} << "Unsupported predicate is used to access index: " << indexName };
        SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_WRONG_INDEX_USAGE, subIssue);
        baseIssue.AddSubIssue(MakeIntrusive<TIssue>(std::move(subIssue)));
        ctx.AddError(baseIssue);
    }

    // Prefix bindings are collected in predicate traversal order, but downstream they are serialized
    // and consumed positionally as the leading key cells in index key order ([prefix..., __ydb_token, doc_id...]).
    // Reorder them to match the index prefix column order so the posting-table read keys are correct.
    if (!result.HasErrors && !prefixColumnsSet.empty()) {
        THashMap<TString, TExprNode::TPtr> byName;
        for (auto& [name, value] : result.PrefixColumns) {
            byName[name] = value;
        }
        TVector<std::pair<TString, TExprNode::TPtr>> ordered;
        ordered.reserve(matchContext.PrefixColumns.size());
        for (const auto& col : matchContext.PrefixColumns) {
            ordered.emplace_back(col, byName.at(col));
        }
        result.PrefixColumns = std::move(ordered);
    }

    return result;
}

TMaybeNode<TExprBase> KqpPushLimitOverFullText(const NYql::NNodes::TExprBase& node, NYql::TExprContext& ctx)
{
    if (!node.Maybe<TCoTopBase>()) {
        return node;
    }

    auto topSort = node.Maybe<TCoTopBase>().Cast();
    auto maybeFlatMap = topSort.Input().Maybe<TCoFlatMapBase>();
    TExprNode::TPtr structNode;
    THashMap<TString, TString> renameMap;
    if (maybeFlatMap) {
        if (!maybeFlatMap.Cast().Input().Maybe<TKqlReadTableFullTextIndex>()) {
            return node;
        }

        if (!IsRenameFlatMapWithMapping(maybeFlatMap.Cast(), structNode, renameMap)) {
            return node;
        }
    }

    auto read = maybeFlatMap ? maybeFlatMap.Cast().Input().Maybe<TKqlReadTableFullTextIndex>() : topSort.Input().Maybe<TKqlReadTableFullTextIndex>();
    if (!read) {
        return node;
    }

    auto settings = TKqpReadTableFullTextIndexSettings::Parse(read.Cast().Settings());
    if (settings.ItemsLimit){
        return node;
    }

    auto directions = GetSortDirection(topSort.SortDirections());
    auto sortingKeys = ExtractSortingKeys(topSort.KeySelectorLambda());

    if (directions != ESortDirection::Reverse || sortingKeys.size() != 1) {
        return node;
    }

    if (sortingKeys.front() != NTableIndex::NFulltext::FullTextRelevanceColumn) {
        auto it = renameMap.find(sortingKeys.front());
        if (it == renameMap.end() || it->second != NTableIndex::NFulltext::FullTextRelevanceColumn) {
            return node;
        }
    }

    settings.SetItemsLimit(topSort.Count().Ptr());

    auto input = ctx.ChangeChild(
        read.Cast().Ref(), TKqlReadTableFullTextIndex::idx_Settings, settings.BuildNode(ctx, node.Pos()).Ptr());

    if (maybeFlatMap) {
        input = ctx.ChangeChild(topSort.Input().Ref(), TCoFlatMap::idx_Input, std::move(input));
    }

    return ctx.ChangeChild(
        node.Ref(), TCoTopSort::idx_Input, std::move(input));
};

TVector<std::pair<TString, TExprNode::TPtr>> ExtractSeedPrefix(TReadMatch& read, TConstArrayRef<TString> prefixColumns)
{
    // An equality predicate on a prefix (leading key) column is usually pushed into the index read
    // as a point key range (KqlReadTableIndex with PointPrefixLen). Extract those values here; any
    // prefix equality that stayed in the lambda is picked up by FindMatchingApply below.
    TVector<std::pair<TString, TExprNode::TPtr>> seedPrefixColumns;
    if (!prefixColumns.empty() && read.Read.IsValid()) {
        auto range = read.Read.Cast().Range();
        auto from = range.From();
        auto to = range.To();
        if (from.Maybe<TKqlKeyInc>() && from.Raw() == to.Raw() && from.ArgCount() >= prefixColumns.size()) {
            for (size_t i = 0; i < prefixColumns.size(); ++i) {
                auto value = from.Arg(i);
                auto inner = value.Maybe<TCoJust>() ? value.Cast<TCoJust>().Input() : value;
                if (inner.Maybe<TCoParameter>() || inner.Maybe<TCoDataCtor>() || IsStructParameterMember(inner)) {
                    seedPrefixColumns.emplace_back(prefixColumns[i], value.Ptr());
                }
            }
        }
    }
    return seedPrefixColumns;
}

// Full-key points and short integer intervals bound the number of document reads.
bool IsSmallRegexPrimaryRange(const IPredicateRangeExtractor::TBuildResult& range,
    const TKikimrTableDescription& table, TMaybe<size_t> rangeLimit)
{
    const auto& keys = table.Metadata->KeyColumnNames;
    constexpr size_t maxKeys = 16;
    // The extractor can widen a point set to a full range when its own limit is exceeded.
    if (!range.ExpectedMaxRanges || *range.ExpectedMaxRanges > Min(maxKeys, rangeLimit.GetOrElse(maxKeys))
        || range.UsedPrefixLen != keys.size()) {
        return false;
    }
    if (range.PointPrefixLen == keys.size()) {
        return true;
    }
    if (*range.ExpectedMaxRanges != 1 || range.PointPrefixLen + 1 != keys.size() || !range.LiteralRange
        || range.LiteralRange->Left.Columns.size() != keys.size() || range.LiteralRange->Right.Columns.size() != keys.size()) {
        return false;
    }
    const auto* type = RemoveOptionalType(table.GetColumnType(keys.back()));
    if (type->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }
    const auto* keyType = type->Cast<TDataExprType>();
    const auto slot = keyType->GetSlot();
    if (slot != EDataSlot::Int32 && slot != EDataSlot::Uint32 && slot != EDataSlot::Int64 && slot != EDataSlot::Uint64) {
        return false;
    }
    const auto& from = range.LiteralRange->Left.Columns.back();
    const auto& to = range.LiteralRange->Right.Columns.back();
    if (!from || !to || !from->GetTypeAnn() || !to->GetTypeAnn()
        || !IsSameAnnotation(*from->GetTypeAnn(), *keyType) || !IsSameAnnotation(*to->GetTypeAnn(), *keyType)) {
        return false;
    }
    if (from->IsCallable(keyType->GetName()) && to->IsCallable(keyType->GetName())) {
        const auto orderedValue = [&](const TExprNode& literal) -> ui64 {
            const auto value = literal.Head().Content();
            // Flip the sign bit so that even the full signed span fits in ui64.
            return IsDataTypeSigned(slot) ? static_cast<ui64>(FromString<i64>(value)) ^ (ui64{1} << 63)
                : FromString<ui64>(value);
        };
        const ui64 lo = orderedValue(*from), hi = orderedValue(*to);
        return hi < lo || hi - lo < maxKeys;
    }
    // BETWEEN $id AND $id + a small nonnegative offset. Overflow gives an empty interval.
    if (from->IsCallable("Parameter") && to->IsCallable("+")) {
        for (size_t i = 0; i < 2; ++i) {
            const auto* base = to->Child(i);
            const auto* offset = to->Child(1 - i);
            ui64 distance;
            if (base->IsCallable("Parameter") && base->Head().Content() == from->Head().Content()
                && offset->IsCallable(keyType->GetName()) && TryFromString(offset->Head().Content(), distance) && distance < maxKeys) {
                return true;
            }
        }
    }
    return false;
}

TExprBase BuildFulltextFallbackScan(const TCoFlatMap& flatMap, const TReadMatch& read,
    const TVector<TString>& prefixColumns, const TVector<std::pair<TString, TExprNode::TPtr>>& prefixBindings,
    TExprNode::TPtr scanCondition, TStringBuf reason, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx,
    TTypeAnnotationContext& typesCtx, bool* preferPrimary = nullptr, TExprNode::TPtr primaryCondition = {})
{
    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
    TExprNode::TPtr prefixFilter;
    if (!prefixBindings.empty()) {
        // Index-key ranges cannot be reused as primary-key ranges. Restore their predicates.
        auto row = ctx.NewArgument(flatMap.Pos(), "scanRow");
        TExprNode::TListType predicates;
        for (const auto& [column, value] : prefixBindings) {
            auto member = Build<TCoMember>(ctx, flatMap.Pos()).Struct(row).Name().Build(column).Done();
            predicates.push_back(ctx.NewCallable(flatMap.Pos(), "==", {member.Ptr(), value}));
        }
        auto predicate = ctx.NewCallable(flatMap.Pos(), "Coalesce", {
            ctx.NewCallable(flatMap.Pos(), "And", std::move(predicates)),
            Build<TCoBool>(ctx, flatMap.Pos()).Literal().Build("false").Done().Ptr()});
        prefixFilter = ctx.NewLambda(flatMap.Pos(), ctx.NewArguments(flatMap.Pos(), {row}),
            ctx.NewCallable(flatMap.Pos(), "OptionalIf", {predicate, row}));
    }

    // Guard the ranges themselves so an indexable pattern never starts a table scan,
    // even when predicate extraction is disabled.
    TExprNode::TListType boundaryItems;
    for (const auto& key : tableDesc.Metadata->KeyColumnNames) {
        const auto* type = ctx.MakeType<TOptionalExprType>(tableDesc.GetColumnType(key));
        boundaryItems.push_back(ctx.NewCallable(flatMap.Pos(), "Nothing", {ExpandType(flatMap.Pos(), *type, ctx)}));
    }
    boundaryItems.push_back(Build<TCoInt32>(ctx, flatMap.Pos()).Literal().Build("0").Done().Ptr());
    auto boundary = ctx.NewList(flatMap.Pos(), std::move(boundaryItems));
    auto fullRange = ctx.NewCallable(flatMap.Pos(), "AsRange", {ctx.NewList(flatMap.Pos(), {boundary, boundary})});
    // These bounds also guide sort elimination and CBO, so keep them conservative.
    TKqpReadTableExplainPrompt prompt;
    size_t extractedRangeCount = 0;
    if (kqpCtx.Config->GetOptPredicateExtract() != EOptionalFlag::Disabled) {
        // Preserve primary-key bounds as well as the guard that disables the fallback.
        const auto settings = MakeKqpExtractorSettings(kqpCtx);
        auto rowFilter = flatMap.Lambda().Ptr();
        // A leading primary key may already be bound by the index prefix, with
        // the rest of a composite point present only in the row predicate.
        auto prefixRangeFilter = prefixFilter;
        if (preferPrimary && prefixFilter && IsPredicateFlatMap(rowFilter->Tail())) {
            auto prefix = ctx.ReplaceNode(prefixFilter->Tail().HeadPtr(), prefixFilter->Head().Head(), rowFilter->Head().HeadPtr());
            auto predicate = ctx.NewCallable(flatMap.Pos(), "And", {rowFilter->Tail().HeadPtr(), prefix});
            rowFilter = ctx.NewLambda(flatMap.Pos(), rowFilter->HeadPtr(), ctx.ChangeChild(rowFilter->Tail(), 0, std::move(predicate)));
            prefixRangeFilter = nullptr;
        }
        for (const auto& filter : {rowFilter, prefixRangeFilter}) {
            if (!filter || !IsPredicateFlatMap(filter->Tail())) {
                continue;
            }
            auto lambda = ctx.DeepCopyLambda(*filter);
            YQL_ENSURE(UpdateLambdaAllArgumentsTypes(lambda, {tableDesc.SchemeNode}, ctx));
            YQL_ENSURE(UpdateLambdaConstraints(lambda, ctx, {TConstraintNode::TListType{}}) != IGraphTransformer::TStatus::Error);
            THashSet<TString> possibleKeys;
            auto extractor = MakePredicateRangeExtractor(settings);
            YQL_ENSURE(extractor->Prepare(lambda, *tableDesc.SchemeNode, possibleKeys, ctx, typesCtx));
            auto extracted = extractor->BuildComputeNode(tableDesc.Metadata->KeyColumnNames, ctx, typesCtx);
            if (extracted.ComputeNode) {
                if (preferPrimary && IsSmallRegexPrimaryRange(extracted, tableDesc, settings.MaxRanges)) {
                    *preferPrimary = true;
                    scanCondition = primaryCondition;
                    reason = "bounded primary-key read for regex search";
                }
                fullRange = ctx.NewCallable(flatMap.Pos(), "RangeIntersect", {fullRange, extracted.ComputeNode->HeadPtr()});
                if (extracted.UsedPrefixLen > prompt.UsedKeyColumns.size()) {
                    prompt.UsedKeyColumns.assign(tableDesc.Metadata->KeyColumnNames.begin(),
                        tableDesc.Metadata->KeyColumnNames.begin() + extracted.UsedPrefixLen);
                    prompt.SetPointPrefixLen(extracted.PointPrefixLen);
                }
                // An intersection can split ranges, so neither input's count bounds the result.
                if (++extractedRangeCount == 1 && extracted.ExpectedMaxRanges) {
                    prompt.SetExpectedMaxRanges(*extracted.ExpectedMaxRanges);
                } else {
                    prompt.ExpectedMaxRanges.Clear();
                }
            }
        }
    }
    auto ranges = ctx.NewCallable(flatMap.Pos(), "RangeFinalize", {
        ctx.NewCallable(flatMap.Pos(), "If", {scanCondition, fullRange, ctx.NewCallable(flatMap.Pos(), "RangeEmpty", {})})});

    TKqpReadTableSettings scanSettings;
    scanSettings.ForcePrimary = true;
    scanSettings.IndexSelectionInfo[read.Index().StringValue()] = reason;
    prompt.IndexSelectionInfo = scanSettings.IndexSelectionInfo;
    auto scan = Build<TKqlReadTableRanges>(ctx, read.Pos())
        .Table(read.Table())
        .Columns(MergeColumns(read.Columns(), prefixColumns, ctx))
        .Ranges(ranges)
        .Settings(scanSettings.BuildNode(ctx, read.Pos()))
        .ExplainPrompt(prompt.BuildNode(ctx, read.Pos()))
        .Done();
    TExprBase scanInput = scan;
    if (prefixFilter) {
        scanInput = Build<TCoFlatMap>(ctx, flatMap.Pos())
            .Input(scan)
            .Lambda(prefixFilter)
            .Done();
        scanInput = Build<TCoExtractMembers>(ctx, flatMap.Pos()).Input(scanInput).Members(read.Columns()).Done();
    }
    return scanInput;
}

// Check the options in the range expression so an absent primary key cannot hide an error.
TExprNode::TPtr ValidateFulltextScanOptions(TPositionHandle pos, TExprContext& ctx,
    const TExprNode::TPtr& defaultOperator, const TExprNode::TPtr& minimumShouldMatch, const TExprNode::TPtr& noSearchTerms)
{
    auto valid = MakeBool<true>(pos, ctx);
    if (!defaultOperator && !minimumShouldMatch) {
        return valid;
    }
    const auto optionValue = [&](const TExprNode::TPtr& setting) {
        if (!setting) {
            return Build<TCoString>(ctx, pos).Literal().Build("").Done().Ptr();
        }
        auto value = setting->TailPtr();
        if (value->IsCallable("Just")) {
            value = value->HeadPtr();
        }
        return value->IsAtom() ? ctx.NewCallable(value->Pos(), "String", {value}) : value;
    };
    auto op = optionValue(defaultOperator);
    TString value, error;
    if (!minimumShouldMatch && ExtractLiteral(op, value) &&
        NTableIndex::NFulltext::DefaultOperatorFromString(value, error) != NTableIndex::NFulltext::EDefaultOperator::Invalid) {
        return valid;
    }
    const auto diagnostic = Build<TKqpFulltextOptionsError>(ctx, pos)
        .DefaultOperator(op)
        .MinimumShouldMatch(optionValue(minimumShouldMatch))
        .HasTerms(minimumShouldMatch ? ctx.NewCallable(pos, "Not", {noSearchTerms}) : MakeBool<false>(pos, ctx))
        .Done().Ptr();
    return Build<TKqpEnsure>(ctx, pos)
        .Value(valid)
        .Predicate(ctx.NewCallable(pos, "Not", {ctx.NewCallable(pos, "Exists", {diagnostic})}))
        .IssueCode().Build(ToString(static_cast<ui32>(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_BAD_REQUEST)))
        .Message(ctx.NewCallable(pos, "Coalesce", {diagnostic, Build<TCoUtf8>(ctx, pos).Literal().Build("").Done().Ptr()}))
        .Done().Ptr();
}

TMaybeNode<TExprBase> KqpRewriteFlatMapOverFullTextMatch(const NYql::NNodes::TExprBase& node, NYql::TExprContext& ctx,
    const TKqpOptimizeContext& kqpCtx, TTypeAnnotationContext& typesCtx)
{
    if (!node.Maybe<TCoFlatMap>()) {
        return node;
    }

    auto flatMap = node.Maybe<TCoFlatMap>().Cast();

    auto read = TReadMatch::MatchFullTextRead(flatMap.Input(), kqpCtx);
    if (!read) {
        return node;
    }

    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
    YQL_ENSURE(tableDesc.Metadata);
    auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(read.Index().Value());
    if (indexDesc->Type != TIndexDescription::EType::GlobalFulltextPlain
        && indexDesc->Type != TIndexDescription::EType::GlobalFulltextRelevance
        && indexDesc->Type != TIndexDescription::EType::GlobalFulltextCompact
        && indexDesc->Type != TIndexDescription::EType::GlobalFulltextCompactRelevance) {
        return {};
    }

    const auto& fulltextMetadataInfo = std::get<NKikimrSchemeOp::TFulltextIndexDescription>(indexDesc->SpecializedIndexDescription);

    TFulltextMatchContext matchContext;
    matchContext.Row = flatMap.Lambda().Args().Arg(0).Raw();
    YQL_ENSURE(fulltextMetadataInfo.GetSettings().columns_size() == 1);
    const auto& textColumn = fulltextMetadataInfo.GetSettings().columns(0);
    matchContext.Column = textColumn.column();
    matchContext.Analyzers = &textColumn.analyzers();
    matchContext.EnableRegex = kqpCtx.Config->FeatureFlags.GetEnableFulltextRegex();

    // Fulltext index key columns are [prefix..., text]; the text column is the last one.
    if (indexDesc->KeyColumns.size() > 1) {
        matchContext.PrefixColumns.assign(indexDesc->KeyColumns.begin(), indexDesc->KeyColumns.end() - 1);
    }
    matchContext.PrefixValues = ExtractSeedPrefix(read, matchContext.PrefixColumns);
    auto result = FindMatchingApply(flatMap.Lambda().Body(), ctx, read.Index().Value(), matchContext);
    if (result.HasErrors) {
        return {};
    }

    auto filterRows = [&](TExprBase input) {
        auto lambda = flatMap.Lambda();
        TExprBase body(ctx.ReplaceNodes(lambda.Body().Ptr(), result.Replaces));
        TNodeOnNodeOwnedMap argReplaces;
        return Build<TCoFlatMap>(ctx, read.Pos())
            .Input(input)
            .Lambda(NewLambdaFrom(ctx, lambda.Pos(), argReplaces, lambda.Args().Ref(), body))
            .Done();
    };
    if (result.Queries.empty()) {
        auto scan = BuildFulltextFallbackScan(flatMap, read, matchContext.PrefixColumns, result.PrefixColumns,
            MakeBool<true>(node.Pos(), ctx), "fallback because regex is not a required predicate", ctx, kqpCtx, typesCtx);
        return filterRows(scan);
    }

    // Keep the driving query first so its named options are used.
    const auto driver = MaxElementBy(result.Queries, [](const auto& query) { return query.Priority(); });
    const auto priority = driver->Priority();
    std::iter_swap(result.Queries.begin(), driver);
    // Only free-text Match/Score needs other predicates to remain residual for scoring/MSM.
    std::erase_if(result.Queries, [priority](const auto& query) { return priority == 2 && query.Priority() < priority; });

    const bool hasRegex = AnyOf(result.Queries, [](const auto& query) { return query.PatternMode == "REGEX"; });
    const bool compactRegex = hasRegex && indexDesc->IsCompact();
    const auto columnType = RemoveOptionalType(tableDesc.GetColumnType(matchContext.Column))->Cast<TDataExprType>();
    TVector<const TExprNode*> exactMatchers;
    const TFulltextQuery* boundRegex = nullptr;
    if (compactRegex && columnType->GetSlot() == EDataSlot::Utf8
        && NFulltext::SupportsExactRegexPostings(textColumn.analyzers())) {
        for (const auto& query : result.Queries) {
            if (!query.RegexGrep) {
                continue;
            }
            TString literal;
            if (ExtractLiteral(query.Query, literal)) {
                if (!NFulltext::ExactRegexPostingTerms(literal, textColumn.analyzers()).empty()) {
                    exactMatchers.push_back(query.RegexGrep.Get());
                }
            } else if (result.Queries.size() == 1 && AllOf(read.Columns(), [&](const auto& col) {
                return col.Value() == matchContext.Column || IsIn(tableDesc.Metadata->KeyColumnNames, col.StringValue());
            })) {
                boundRegex = &query;
            }
        }
    }
    TVector<TExprBase> queryData;
    for(const auto& query : result.Queries) {
        if (!query.PatternMode.empty()) {
            queryData.push_back(Build<TExprList>(ctx, node.Pos())
                .Add(TExprBase(query.Query))
                .Add(Build<TCoString>(ctx, node.Pos()).Literal().Build(query.Escape ? TString(1, *query.Escape) : TString()).Done())
                .Add(Build<TCoAtom>(ctx, node.Pos()).Value(query.PatternMode).Done())
                .Done());
            continue;
        }

        if (!queryData.empty()) {
            queryData.push_back(Build<TCoString>(ctx, node.Pos()).Literal().Build(" ").Done());
        }

        queryData.push_back(TExprBase(query.Query));
    }

    auto searchColumn = TExprBase(result.Queries[0].Column).Maybe<TCoMember>().Cast();

    auto searchColumns = Build<TCoAtomList>(ctx, node.Pos())
        .Add(Build<TCoAtom>(ctx, node.Pos())
            .Value(searchColumn.Name().StringValue())
            .Done())
        .Done();

    TVector<TCoAtom> resultColumnsVector;
    for(const auto& column: read.Columns()) {
        resultColumnsVector.push_back(column);
    }

    if (result.Queries[0].IsScoreQuery()) {
        resultColumnsVector.push_back(Build<TCoAtom>(ctx, node.Pos())
            .Value(NTableIndex::NFulltext::FullTextRelevanceColumn)
            .Done());
    }

    auto settings = result.Settings(ctx, node.Pos());

    auto resultColumns = Build<TCoAtomList>(ctx, node.Pos())
        .Add(resultColumnsVector)
        .Done();

    auto indexRead = Build<TKqlReadTableFullTextIndex>(ctx, node.Pos())
        .Table(read.Table())
        .Index(read.Index())
        .Columns(resultColumns.Ptr())
        .Query<TExprList>().Add(queryData).Build()
        .QueryColumns(searchColumns.Ptr())
        .Settings<TCoNameValueTupleList>().Add(settings).Build()
        .Done();

    // A scan can replace the index only when every predicate is checked again on each row.
    const bool canUseScanFallback = matchContext.HasNgrams() && AllOf(result.Queries, [](const TFulltextQuery& query) {
        return !query.PatternMode.empty();
    });
    TExprBase input = indexRead;
    // Key-only projections with an exact posting usually need no fallback at all.
    const auto& lastKey = tableDesc.Metadata->KeyColumnNames.back();
    const auto& options = result.Queries.front().NamedOptions;
    const auto defaultOperator = options ? GetSetting(*options, TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName) : nullptr;
    TStringBuf scanReason;
    for (const auto& query : result.Queries) {
        scanReason = query.RegexScanReason(columnType->GetSlot() == EDataSlot::String);
        if (scanReason) {
            break;
        }
    }
    // Pattern options include Mode. Other settings may depend on how many terms the reader extracts.
    const bool checkPrimaryKey = compactRegex && (IsIn(matchContext.PrefixColumns, lastKey)
        || AnyOf(read.Columns(), [&](const auto& column) { return column.Value() == lastKey; }))
        && (!options || options->ChildrenSize() <= (defaultOperator ? 2u : 1u));
    if (scanReason || (canUseScanFallback && (exactMatchers.empty() || checkPrimaryKey))) {
        // Use exactly the source's pattern extraction, including escapes and literal modes.
        TString analyzers;
        YQL_ENSURE(textColumn.analyzers().SerializeToString(&analyzers));
        auto analyzerSettings = Build<TCoString>(ctx, node.Pos()).Literal().Build(analyzers).Done().Ptr();
        auto hasTerms = [&](const TFulltextQuery& query, TStringBuf mode) {
            auto tokens = ctx.NewCallable(node.Pos(), TFulltextAnalyze::CallableName(), {
                query.Query,
                analyzerSettings,
                ctx.NewAtom(node.Pos(), ToString(static_cast<ui32>(NFulltext::EIndexMode::FulltextQuery))),
                ctx.NewAtom(node.Pos(), mode),
                Build<TCoString>(ctx, node.Pos()).Literal().Build(query.Escape ? TString(1, *query.Escape) : TString()).Done().Ptr()});
            return ctx.NewCallable(node.Pos(), "HasItems", {tokens});
        };
        TExprNode::TListType emptyPatterns;
        for (const auto& query : result.Queries) {
            emptyPatterns.push_back(ctx.NewCallable(node.Pos(), "Not", {hasTerms(query, query.PatternMode)}));
        }
        auto noSearchTerms = emptyPatterns.size() == 1 ? emptyPatterns.front()
            : ctx.NewCallable(node.Pos(), "And", std::move(emptyPatterns));

        auto primaryCondition = MakeBool<true>(node.Pos(), ctx);
        if (hasRegex && options) {
            const auto minimumShouldMatch = GetSetting(*options, TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName);
            primaryCondition = ValidateFulltextScanOptions(node.Pos(), ctx, defaultOperator, minimumShouldMatch, noSearchTerms);
        }
        if (scanReason) {
            auto scan = BuildFulltextFallbackScan(flatMap, read, matchContext.PrefixColumns, result.PrefixColumns,
                primaryCondition, scanReason, ctx, kqpCtx, typesCtx);
            return filterRows(scan);
        }
        bool preferPrimary = false;
        auto scanInput = BuildFulltextFallbackScan(flatMap, read, matchContext.PrefixColumns, result.PrefixColumns,
            noSearchTerms, "fallback when analyzer extracts no search terms", ctx, kqpCtx, typesCtx,
            checkPrimaryKey ? &preferPrimary : nullptr, primaryCondition);
        if (preferPrimary) {
            return filterRows(scanInput);
        }
        if (boundRegex) {
            // Give the pattern to exactly one index read. An empty pattern yields no
            // postings. Only the branch proven exact can project away the search text.
            const auto pattern = boundRegex->Query->IsCallable("Just") ? boundRegex->Query->HeadPtr() : boundRegex->Query;
            const auto empty = ctx.NewCallable(node.Pos(), pattern->GetTypeAnn()->Cast<TDataExprType>()->GetName(),
                {ctx.NewAtom(node.Pos(), "")});
            const auto exact = hasTerms(*boundRegex, "REGEX_EXACT");
            auto guarded = [&](bool exactBranch) {
                auto selected = ctx.NewCallable(node.Pos(), "If", {exact, exactBranch ? pattern : empty, exactBranch ? empty : pattern});
                auto query = ctx.ChangeChild(indexRead.Query().Item(0).Ref(), 0, std::move(selected));
                return TExprBase(ctx.ChangeChild(indexRead.Ref(), TKqlReadTableFullTextIndex::idx_Query,
                    ctx.NewList(node.Pos(), {std::move(query)})));
            };
            const auto residual = filterRows(guarded(false));
            const auto scan = filterRows(scanInput);
            result.Replaces[boundRegex->RegexGrep.Get()] = MakeBool<true>(node.Pos(), ctx);
            return Build<TCoExtend>(ctx, node.Pos()).Add(filterRows(guarded(true))).Add(residual).Add(scan).Done();
        }
        // The guards select the access path, not Extend: the index returns no rows without terms,
        // and the scan has empty ranges with terms. Both use the same query and analyzer.
        if (exactMatchers.empty()) {
            input = Build<TCoExtend>(ctx, node.Pos()).Add(indexRead).Add(scanInput).Done();
        }
    }
    // Only a posting proves the matcher true. The primary read checks it on the row.
    for (const auto* matcher : exactMatchers) {
        result.Replaces[matcher] = MakeBool<true>(node.Pos(), ctx);
    }
    return filterRows(input);
}

TMaybeNode<TExprBase> KqpSelectJsonIndex(const NYql::NNodes::TExprBase& node, NYql::TExprContext& ctx, const TKqpOptimizeContext& kqpCtx) {
    if (!kqpCtx.Config->FeatureFlags.GetEnableJsonIndexAutoSelect()) {
        return node;
    }

    if (!node.Maybe<TCoFlatMap>()) {
        return node;
    }

    auto flatMap = node.Cast<TCoFlatMap>();
    if (!flatMap.Input().Maybe<TKqlReadTableRanges>()) {
        return node;
    }

    auto read = flatMap.Input().Cast<TKqlReadTableRanges>();
    auto readSettings = TKqpReadTableSettings::Parse(read.Settings());
    if (readSettings.ForcePrimary) {
        return node;
    }

    const auto& mainTableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, read.Table().Path());
    if (mainTableDesc.Metadata->Kind == EKikimrTableKind::Olap) {
        return node;
    }

    if (!read.Ranges().Maybe<TCoVoid>()) {
        return node;
    }

    TString selectedIndex;
    std::expected<TJsonIndexSettings, TIssue> expectedSettings;
    std::optional<TIssue> selectionWarning;
    for (const auto& indexInfo : mainTableDesc.Metadata->Indexes) {
        if (indexInfo.Type != TIndexDescription::EType::GlobalJson && indexInfo.Type != TIndexDescription::EType::GlobalJsonCompact) {
            continue;
        }
        if (indexInfo.State != TIndexDescription::EIndexState::Ready) {
            continue;
        }

        THashSet<TString> jsonIndexedColumns;
        jsonIndexedColumns.insert(indexInfo.KeyColumns.back());

        TVector<TString> prefixColumns;
        if (indexInfo.KeyColumns.size() > 1) {
            prefixColumns.assign(indexInfo.KeyColumns.begin(), indexInfo.KeyColumns.end() - 1);
        }

        expectedSettings = CollectJsonIndexPredicate(flatMap.Lambda().Body(), node, ctx,
            jsonIndexedColumns, prefixColumns, {}, EJsonIndexSelectionMode::Automatic,
            flatMap.Lambda().Args().Arg(0).Raw());

        if (expectedSettings.has_value()) {
            selectedIndex = indexInfo.Name;
            break;
        }

        if (!selectionWarning &&
            expectedSettings.error().GetCode() == EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_WRONG_INDEX_USAGE)
        {
            selectionWarning = expectedSettings.error();
        }
    }

    if (selectedIndex.empty()) {
        if (selectionWarning) {
            ctx.AddWarning(*selectionWarning);
        }
        return node;
    }

    if (readSettings.Sampling) {
        ctx.AddError(TIssue(ctx.GetPosition(read.Pos()), "Sampling is not supported for index reads"));
        return {};
    }

    // clang-format off
    auto searchColumns = Build<TCoAtomList>(ctx, node.Pos())
        .Add(Build<TCoAtom>(ctx, node.Pos()).Value(expectedSettings->ColumnName).Done())
        .Done();

    auto newInput = Build<TKqlReadTableFullTextIndex>(ctx, node.Pos())
        .Table(read.Table())
        .Index(Build<TCoAtom>(ctx, node.Pos()).Value(selectedIndex).Done())
        .Columns(read.Columns())
        .Query<TExprList>().Build()
        .QueryColumns(searchColumns.Ptr())
        .Settings(expectedSettings->Settings.BuildNode(ctx, node.Pos()))
        .Done();

    return Build<TCoFlatMap>(ctx, node.Pos())
        .Input(newInput)
        .Lambda(flatMap.Lambda())
        .Done();
    // clang-format on
}

TMaybeNode<TExprBase> KqpRewriteFlatMapOverJsonRead(
    const NYql::NNodes::TExprBase& node, NYql::TExprContext& ctx, const TKqpOptimizeContext& kqpCtx) {
    if (!node.Maybe<TCoFlatMap>()) {
        return node;
    }

    auto flatMap = node.Maybe<TCoFlatMap>().Cast();
    auto read = TReadMatch::MatchJsonRead(flatMap.Input(), kqpCtx);
    if (!read) {
        return node;
    }

    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
    YQL_ENSURE(tableDesc.Metadata);

    auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(read.Index().Value());
    if (indexDesc->Type != TIndexDescription::EType::GlobalJson && indexDesc->Type != TIndexDescription::EType::GlobalJsonCompact) {
        return {};
    }

    if (indexDesc->State != TIndexDescription::EIndexState::Ready) {
        return {};
    }

    THashSet<TString> jsonIndexedColumns;
    jsonIndexedColumns.insert(indexDesc->KeyColumns.back());

    TVector<TString> prefixColumns;
    if (indexDesc->KeyColumns.size() > 1) {
        prefixColumns.assign(indexDesc->KeyColumns.begin(), indexDesc->KeyColumns.end() - 1);
    }

    auto seedPrefixColumns = ExtractSeedPrefix(read, prefixColumns);
    auto expectedSettings = CollectJsonIndexPredicate(flatMap.Lambda().Body(), node, ctx, jsonIndexedColumns,
        prefixColumns, seedPrefixColumns, EJsonIndexSelectionMode::Explicit,
        flatMap.Lambda().Args().Arg(0).Raw());
    if (!expectedSettings.has_value()) {
        ctx.AddError(expectedSettings.error());
        return {};
    }

    // clang-format off
    const auto& jsonIndexSettings = expectedSettings.value();
    auto searchColumns = Build<TCoAtomList>(ctx, node.Pos())
        .Add(Build<TCoAtom>(ctx, node.Pos()).Value(jsonIndexSettings.ColumnName).Done())
        .Done();

    auto newInput = Build<TKqlReadTableFullTextIndex>(ctx, node.Pos())
        .Table(read.Table())
        .Index(read.Index())
        .Columns(read.Columns())
        .Query<TExprList>().Build()
        .QueryColumns(searchColumns.Ptr())
        .Settings(jsonIndexSettings.Settings.BuildNode(ctx, node.Pos()))
        .Done();

    return Build<TCoFlatMap>(ctx, node.Pos())
        .Input(newInput)
        .Lambda(flatMap.Lambda())
        .Done();
    // clang-format on
}

// Parse-once accessor over a HybridRank node's arguments.
//
// HybridRank takes N >= 2 positional scoring expressions (each a FullTextScore or a Knn
// distance/similarity) followed by optional named tuple arguments. With named args present the node
// becomes (HybridRank (List pos...) (AsStruct '(name value) ...)); otherwise the children are the
// scoring expressions directly. THybridRankSettings::Parse reads both shapes once and exposes typed
// getters. Validation failures are reported via Error (the caller turns it into a BAD_REQUEST issue);
// the per-tuple overrides (Weights, Limits, Indexes) are positionally parallel to the scoring args.
struct THybridRankSettings {
    static THybridRankSettings Parse(const TExprNode::TPtr& hybridRank, TExprContext& ctx);

    const TVector<TExprNode::TPtr>& ScoringArgs() const { return ScoringArgs_; }
    const TString& Mode() const { return Mode_; }
    double K(const TKqpOptimizeContext& kqpCtx) const {
        return K_.GetOrElse(kqpCtx.Config->HybridSearchK.Get().GetOrElse(60.0));
    }
    bool Normalize() const { return Normalize_.GetOrElse(true); }
    double Weight(size_t i) const { return i < Weights_.size() ? Weights_[i] : 1.0; }
    TMaybe<ui64> Limit(size_t i) const { return i < Limits_.size() ? Limits_[i] : Nothing(); }
    TMaybe<TString> IndexOverride(size_t i) const {
        return i < IndexOverrides_.size() ? IndexOverrides_[i] : Nothing();
    }
    // The custom fusion lambda (... AS RankLambda / ScoreLambda), or null when fusion uses the built-in
    // Mode (rrf/linear). IsScoreLambda() is true for ScoreLambda (fuses raw Double scores) and false for
    // RankLambda (fuses Int64 ranks).
    const TExprNode::TPtr& CustomLambda() const { return CustomLambda_; }
    bool IsScoreLambda() const { return IsScoreLambda_; }

    TMaybe<TString> Error;

private:
    static TMaybe<TString> GetStringElem(const TExprNode::TPtr& n) {
        if (n->IsCallable("String") && n->ChildrenSize() >= 1 && n->Head().IsAtom()) {
            return TString(n->Head().Content());
        }
        return {};
    }
    static TMaybe<ui64> GetIntElem(const TExprNode::TPtr& n) {
        ui64 v = 0;
        if (n->ChildrenSize() >= 1 && n->Head().IsAtom() && TryFromString<ui64>(n->Head().Content(), v)) {
            return v;
        }
        return {};
    }
    static TMaybe<double> GetDoubleElem(const TExprNode::TPtr& n) {
        double v = 0;
        if (n->ChildrenSize() >= 1 && n->Head().IsAtom() && TryFromString<double>(n->Head().Content(), v)) {
            return v;  // accepts both integer (2) and double (0.2) numeric literals
        }
        return {};
    }

    TVector<TExprNode::TPtr> ScoringArgs_;
    TString Mode_ = "rrf";              // 'rrf' (Reciprocal Rank Fusion) or 'linear' (min-max normalized scores)
    TMaybe<double> K_;                  // RRF constant override
    TMaybe<bool> Normalize_;            // linear-only; default true (min-max normalize before fusing)
    TVector<double> Weights_;           // parallel to ScoringArgs_, or empty => all 1.0
    TVector<TMaybe<ui64>> Limits_;      // parallel to ScoringArgs_, or empty => factor * LIMIT
    TVector<TMaybe<TString>> IndexOverrides_;  // parallel to ScoringArgs_, or empty => auto-detect
    TExprNode::TPtr CustomLambda_;      // custom fusion lambda (RankLambda/ScoreLambda), null => built-in Mode
    bool IsScoreLambda_ = false;        // CustomLambda_ fuses raw Double scores (ScoreLambda) vs Int64 ranks
};

THybridRankSettings THybridRankSettings::Parse(const TExprNode::TPtr& hybridRank, TExprContext& ctx) {
    Y_UNUSED(ctx);
    THybridRankSettings s;
    auto fail = [&](const TString& msg) {
        s.Error = msg;
        return s;
    };

    // Named-arg form: head is a tuple (List of positional args), child 1 is the AsStruct of options.
    const bool hasNamedArgs = hybridRank->Head().GetTypeAnn()
        && hybridRank->Head().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Tuple;
    if (!hasNamedArgs) {
        s.ScoringArgs_.assign(hybridRank->Children().begin(), hybridRank->Children().end());
        return s;
    }

    const auto& positional = hybridRank->Head();
    s.ScoringArgs_.assign(positional.Children().begin(), positional.Children().end());
    const auto n = s.ScoringArgs_.size();

    // Two trailing children carry a custom fusion lambda: a "rank"/"score" marker (child 2) followed by the
    // lambda (child 3); see the SQL frontend, which lifts them out of the named-args struct (a lambda is not
    // a struct-field value). The marker comes first because it selects the lambda's value type. The lambda
    // replaces the built-in fusion.
    if (hybridRank->ChildrenSize() >= 4) {
        const auto& kind = hybridRank->Child(2);
        s.IsScoreLambda_ = kind->IsAtom() && kind->Content() == "score";
        s.CustomLambda_ = hybridRank->ChildPtr(3);
    }
    auto fuseConflict = [&](const TStringBuf opt) {
        return fail(TStringBuilder() << "'" << opt << "' cannot be combined with a custom "
            << (s.IsScoreLambda_ ? "ScoreLambda" : "RankLambda") << "; "
            "fold the weights and the fusion constant into the lambda body");
    };

    // Validate one (Weights/Limits/Indexes) tuple: its arity must equal the scoring-arg count, and each
    // element must parse via `parseElem`. Returns the parsed vector or records a precise error.
    auto parseTuple = [&](const TStringBuf name, const TExprNode::TPtr& value, auto parseElem,
                          const TStringBuf elemKind) -> bool {
        if (value->ChildrenSize() != n) {
            s.Error = TStringBuilder() << name << " has " << value->ChildrenSize()
                << " entries but there are " << n << " scoring arguments";
            return false;
        }
        for (const auto& elem : value->Children()) {
            if (!parseElem(elem)) {
                s.Error = TStringBuilder() << name << " must be a tuple of " << elemKind
                    << ", one per scoring argument";
                return false;
            }
        }
        return true;
    };

    for (const auto& member : hybridRank->Child(1)->Children()) {
        if (member->ChildrenSize() != 2 || !member->Head().IsAtom()) {
            continue;
        }
        const auto name = member->Head().Content();
        const auto value = member->ChildPtr(1);
        if (name == "Indexes") {
            s.IndexOverrides_.clear();
            if (!parseTuple("Indexes", value, [&](const TExprNode::TPtr& e) {
                    auto v = GetStringElem(e);
                    if (v) { s.IndexOverrides_.push_back(v); }
                    return v.Defined();
                }, "string literals")) {
                return s;
            }
        } else if (name == "Limits") {
            s.Limits_.clear();
            if (!parseTuple("Limits", value, [&](const TExprNode::TPtr& e) {
                    auto v = GetIntElem(e);
                    if (v) { s.Limits_.push_back(v); }
                    return v.Defined();
                }, "positive integer literals")) {
                return s;
            }
        } else if (name == "Weights") {
            if (s.CustomLambda_) {
                return fuseConflict("Weights");
            }
            s.Weights_.clear();
            if (!parseTuple("Weights", value, [&](const TExprNode::TPtr& e) {
                    auto v = GetDoubleElem(e);
                    if (v) { s.Weights_.push_back(*v); }
                    return v.Defined();
                }, "numeric literals")) {
                return s;
            }
        } else if (name == "K" || name == "k") {
            if (s.CustomLambda_) {
                return fuseConflict("K");
            }
            double kv = 0;
            if (value->ChildrenSize() < 1 || !value->Head().IsAtom() || !TryFromString<double>(value->Head().Content(), kv)) {
                return fail("K must be a numeric literal (the RRF constant), e.g. 60.0 AS K");
            }
            s.K_ = kv;
        } else if (name == "Mode") {
            if (s.CustomLambda_) {
                return fuseConflict("Mode");
            }
            if (!value->IsCallable("String") || value->ChildrenSize() < 1 || !value->Head().IsAtom()) {
                return fail("Mode must be a string literal: \"rrf\" or \"linear\"");
            }
            TString modeStr{value->Head().Content()};
            modeStr.to_lower();  // accept "RRF"/"Linear" too
            s.Mode_ = modeStr;
            if (s.Mode_ != "rrf" && s.Mode_ != "linear") {
                return fail(TStringBuilder() << "unknown Mode '" << value->Head().Content() << "'; expected \"rrf\" or \"linear\"");
            }
        } else if (name == "Normalize") {
            if (s.CustomLambda_) {
                return fuseConflict("Normalize");
            }
            if (!value->IsCallable("Bool") || value->ChildrenSize() < 1 || !value->Head().IsAtom()) {
                return fail("Normalize must be a boolean literal: true or false");
            }
            s.Normalize_ = (value->Head().Content() == "true");
        } else {
            // RankLambda/ScoreLambda never reach here: the SQL frontend lifts them to positional children.
            return fail(TStringBuilder() << "unknown named argument '" << name << "'; expected Indexes, Limits, K, Mode, Weights or Normalize (or a RankLambda/ScoreLambda fusion lambda)");
        }
    }
    return s;
}

// Rewrites a hybrid search query:
//
//   SELECT ... FROM t
//   ORDER BY HybridRank(FullTextScore(c1, $q), Knn::CosineDistance(c2, $v), ...) [DESC]
//   LIMIT k
//
// into N independent index sub-queries (fulltext relevance scans and vector kmeans-tree scans),
// each bounded to an internal limit, whose results are fused with Reciprocal Rank Fusion (RRF).
//
// The scoring expressions may appear in any order and any mix: each is classified by inspecting the
// expression (a FullTextScore is a fulltext branch; a Knn distance/similarity is a vector branch).
// Unlike the standalone fulltext/vector rewrites this query names no index via VIEW (it needs several),
// so the rule resolves each branch's index from the table metadata by matching the scored column: a
// FullTextScore column selects a legacy or compact fulltext relevance index, a Knn column selects a
// GlobalSyncVectorKMeansTree index. An explicit (...) AS Indexes override (one name per scoring arg)
// disambiguates. On any misuse it raises a precise error; queries it cannot rewrite fall through to the
// peephole HybridRank stub, which fails with a clear message rather than returning wrong results.
TMaybeNode<TExprBase> KqpRewriteHybridRankTopSort(const TExprBase& node, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx)
{
    if (!node.Maybe<TCoTopBase>()) {
        return node;
    }
    auto top = node.Cast<TCoTopBase>();

    // The sort key of a hybrid query is HybridRank(...). Find that marker callable in the key selector.
    TExprNode::TPtr hybridRank;
    VisitExpr(top.KeySelectorLambda().Body().Ptr(), [&](const TExprNode::TPtr& n) {
        if (hybridRank) {
            return false;
        }
        if (n->IsCallable("HybridRank")) {
            hybridRank = n;
            return false;
        }
        return true;
    });
    if (!hybridRank) {
        return node;
    }

    auto addError = [&](const TString& message) -> TMaybeNode<TExprBase> {
        TIssue issue{ctx.GetPosition(hybridRank->Pos()), TStringBuilder() << "HybridRank: " << message};
        SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_BAD_REQUEST, issue);
        ctx.AddError(issue);
        return {};
    };

    // Feature kill-switch (TableServiceConfig.EnableHybridSearch, on by default). Checked only after a
    // HybridRank marker is confirmed, so non-hybrid TopSort/Top queries are untouched. Failing here with a
    // clear message is better than skipping the rewrite and letting the bare HybridRank reach the peephole
    // stub (ExpandHybridRankBuiltin), which fails at runtime with a cryptic "could not be rewritten".
    if (!kqpCtx.Config->GetEnableHybridSearch()) {
        return addError("hybrid search is disabled (set TableServiceConfig.EnableHybridSearch=true to enable)");
    }

    if (top.KeySelectorLambda().Body().Ptr() != hybridRank) {
        return addError("must be the entire ORDER BY key; it cannot be negated or combined with other expressions");
    }

    auto findFulltextScore = [](const TExprNode::TPtr& root) -> TExprNode::TPtr {
        TExprNode::TPtr found;
        VisitExpr(root, [&](const TExprNode::TPtr& n) {
            if (found) {
                return false;
            }
            if (n->IsCallable("FulltextScore")) {
                found = n;
                return false;
            }
            return true;
        });
        return found;
    };
    // Match the Knn distance/similarity functions, not helpers like Knn::ToBinaryString* which may also
    // appear in the vector argument (e.g. when the search target is packed inline). Distances rank
    // smaller-is-better, similarities larger-is-better; each branch is sorted in the matching direction and
    // linear fusion normalizes accordingly (see TBranch::IsSimilarity below).
    static const THashSet<TStringBuf> knnDistanceMethods = {
        "Knn.CosineDistance", "Knn.ManhattanDistance", "Knn.EuclideanDistance",
    };
    static const THashSet<TStringBuf> knnSimilarityMethods = {
        "Knn.CosineSimilarity", "Knn.InnerProductSimilarity",
    };
    auto findKnnApply = [](const TExprNode::TPtr& root) -> TMaybeNode<TCoApply> {
        TMaybeNode<TCoApply> found;
        VisitExpr(root, [&](const TExprNode::TPtr& n) {
            if (found.IsValid()) {
                return false;
            }
            if (auto apply = TExprBase(n).Maybe<TCoApply>()) {
                if (auto udf = apply.Cast().Callable().Maybe<TCoUdf>(); udf
                    && (knnDistanceMethods.contains(udf.Cast().MethodName().Value())
                        || knnSimilarityMethods.contains(udf.Cast().MethodName().Value()))) {
                    found = apply.Cast();
                    return false;
                }
            }
            return true;
        });
        return found;
    };

    // Parse the positional scoring args plus the optional named tuple arguments (Mode, Weights, Limits,
    // Indexes, K, Normalize). The per-tuple overrides are positionally parallel to the scoring args.
    auto settings = THybridRankSettings::Parse(hybridRank, ctx);
    if (settings.Error) {
        return addError(*settings.Error);
    }
    const auto& scoringArgs = settings.ScoringArgs();
    if (scoringArgs.size() < 2) {
        return addError("expects at least 2 arguments: scoring expressions to fuse (a fulltext score and/or a vector distance)");
    }

    // The input under the TopSort must be a plain main-table read (optionally wrapped in a projection/filter FlatMap).
    auto input = top.Input();
    auto maybeFlatMap = input.Maybe<TCoFlatMap>();
    TExprBase readBase = maybeFlatMap ? maybeFlatMap.Cast().Input() : input;
    auto maybeRead = readBase.Maybe<TKqlReadTableRanges>();
    if (!maybeRead) {
        // Not a shape we can rewrite yet (e.g. already an index read); leave it for the peephole stub.
        return node;
    }
    auto read = maybeRead.Cast();

    if (TKqpReadTableSettings::Parse(read).Sampling) {
        return addError("Sampling is not supported for index reads");
    }

    const auto& tableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, read.Table().Path());
    YQL_ENSURE(tableDesc.Metadata);

    const auto& pkColumns = tableDesc.Metadata->KeyColumnNames;

    TExprNode::TPtr origArg;
    TExprNode::TPtr origPred; // over origArg; null => no WHERE filter
    TExprNode::TPtr origProj; // AsStruct over origArg; null => emit the read columns as-is

    if (maybeFlatMap) {
        const auto origLambda = maybeFlatMap.Cast().Lambda();
        origArg = origLambda.Args().Arg(0).Ptr();
        const auto origBody = origLambda.Body();

        if (auto optIf = origBody.Maybe<TCoOptionalIf>()) {
            origPred = optIf.Cast().Predicate().Ptr();
            origProj = optIf.Cast().Value().Ptr();
        } else if (auto just = origBody.Maybe<TCoJust>()) {
            origProj = just.Cast().Input().Ptr();
        } else {
            return node;
        }

        if (origProj == origArg) {
            origProj = nullptr;
        } else if (!TExprBase(origProj).Maybe<TCoAsStruct>()) {
            return node;
        }
    }

    auto columnInList = [](const TVector<TString>& cols, const TString& name) {
        for (const auto& c : cols) {
            if (c == name) {
                return true;
            }
        }
        return false;
    };

    using TPrefixColumns = TVector<std::pair<TString, TExprNode::TPtr>>;
    auto extractEqualityColumns = [&](const THashSet<TString>& columns) {
        TPrefixColumns extracted;
        if (!origPred) {
            return extracted;
        }

        static const THashSet<TString> allowedWrappers = {"And", "Just", "AssumeStrict"};

        TExprVisitPtrFunc extract = [&](const TExprNode::TPtr& expr) {
            TryExtractPrefixValuesImpl(expr, columns, extracted, origArg.Get());

            if (auto optionalIf = TExprBase(expr).Maybe<TCoOptionalIf>()) {
                VisitExpr(optionalIf.Cast().Predicate().Ptr(), extract);
                return false;
            }

            if (auto coalesce = TExprBase(expr).Maybe<TCoCoalesce>()) {
                auto defaultValue = coalesce.Cast().Value().Maybe<TCoBool>();
                if (defaultValue && defaultValue.Cast().Literal().Value() == "false") {
                    VisitExpr(coalesce.Cast().Predicate().Ptr(), extract);
                }
                return false;
            }

            return allowedWrappers.contains(expr->Content());
        };
        VisitExpr(origPred, extract);
        return extracted;
    };

    auto extractPrefixColumns = [&](const TIndexDescription& index) -> TMaybe<TPrefixColumns> {
        if (index.KeyColumns.size() <= 1) {
            return TPrefixColumns{};
        }

        THashSet<TString> prefixColumnSet;
        for (size_t i = 0; i + 1 < index.KeyColumns.size(); ++i) {
            prefixColumnSet.insert(index.KeyColumns[i]);
        }
        const auto extracted = extractEqualityColumns(prefixColumnSet);

        TPrefixColumns ordered;
        ordered.reserve(index.KeyColumns.size() - 1);

        for (size_t i = 0; i + 1 < index.KeyColumns.size(); ++i) {
            const auto& prefixColumn = index.KeyColumns[i];
            auto value = FindIf(extracted, [&](const auto& item) {
                return item.first == prefixColumn;
            });
            if (value == extracted.end()) {
                return Nothing();
            }
            ordered.emplace_back(prefixColumn, value->second);
        }
        return ordered;
    };

    auto isFulltextRelevanceIndex = [](const TIndexDescription& index) {
        return index.Type == TIndexDescription::EType::GlobalFulltextRelevance
            || index.Type == TIndexDescription::EType::GlobalFulltextCompactRelevance;
    };

    // ---------------------------------------------------------------------------------------------
    // Classify each scoring argument into a branch and resolve its index, then fuse the branches.
    // ---------------------------------------------------------------------------------------------
    enum class EBranchKind { Fulltext, VectorDistance, VectorSimilarity };
    struct TBranch {
        EBranchKind Kind;
        TExprNode::TPtr ScoreExpr;     // the raw scoring expression node
        TString ScoredColumn;          // the FullTextScore / Knn column it references
        TExprNode::TPtr FulltextQuery; // normalized positional query expression for a fulltext branch
        TExprNode::TPtr FulltextNamedOptions;
        TString IndexName;             // resolved (override or auto-detected)
        double Weight;
        TMaybe<ui64> LimitOverride;
        size_t Index;                  // position; used for unique synthetic column names
        bool IsSimilarity;             // fulltext relevance and Knn similarities rank larger-is-better
        TPrefixColumns PrefixColumns;  // ordered equality bindings for index key columns before the scored column
        // Filled during build:
        TExprNode::TPtr List;          // ordered {pk, ScoreCol} candidate list
        TString ScoreCol;              // relevance column (fulltext) or per-branch distance column (vector)
    };

    TVector<TBranch> branches;
    branches.reserve(scoringArgs.size());
    for (size_t i = 0; i < scoringArgs.size(); ++i) {
        const auto& arg = scoringArgs[i];
        const auto ftScore = findFulltextScore(arg);
        const auto knnApply = findKnnApply(arg);

        TBranch b;
        b.Index = i;
        b.ScoreExpr = arg;
        b.Weight = settings.Weight(i);
        b.LimitOverride = settings.Limit(i);

        const TStringBuilder branchId = TStringBuilder() << "argument " << (i + 1);
        const auto indexOverride = settings.IndexOverride(i);

        if (ftScore && !knnApply.IsValid()) {
            // ---- Fulltext relevance branch ----
            if (arg != ftScore) {
                return addError(TStringBuilder() << branchId << " must be a bare FullTextScore expression; "
                    "wrapping it would change scoring semantics that HybridRank cannot preserve; "
                    "use Weights or ScoreLambda instead");
            }
            b.Kind = EBranchKind::Fulltext;
            b.IsSimilarity = true;

            auto parsedFulltext = TFulltextQuery::Match(ftScore, ctx);
            if (parsedFulltext.NamedOptions) {
                for (const auto& arg : parsedFulltext.NamedOptions->Children()) {
                    const auto option = TExprBase(arg).Cast<TCoNameValueTuple>();
                    const TString name = option.Name().StringValue();
                    const TExprBase value = option.Value().Cast();

                    if (name == TKqpReadTableFullTextIndexSettings::BFactorSettingName
                        || name == TKqpReadTableFullTextIndexSettings::K1FactorSettingName)
                    {
                        if (!FloatingPointOrParameter(value)) {
                            return addError(TStringBuilder() << "FullTextScore named argument '" << name << "' (" << branchId
                                << ") must be a Float or Double literal or parameter");
                        }
                    } else if (name == TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName
                        || name == TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName)
                    {
                        if (!StringOrAtomOrParameter(value)) {
                            return addError(TStringBuilder() << "FullTextScore named argument '" << name << "' (" << branchId
                                << ") must be a string literal or parameter");
                        }
                    } else {
                        return addError(TStringBuilder() << "unsupported FullTextScore named argument '" << name << "' (" << branchId
                            << "); supported arguments are DefaultOperator, MinimumShouldMatch, K1, and B");
                    }
                }
            }

            if (!parsedFulltext.IsValid()) {
                return addError(TStringBuilder() << "the first argument of FullTextScore (" << branchId << ") must reference a table column");
            }

            auto ftColumnMember = TExprBase(parsedFulltext.Column).Maybe<TCoMember>();
            if (!ftColumnMember) {
                return addError(TStringBuilder() << "the first argument of FullTextScore (" << branchId << ") must reference a table column");
            }

            b.ScoredColumn = ftColumnMember.Cast().Name().StringValue();
            b.FulltextQuery = parsedFulltext.Query;
            b.FulltextNamedOptions = parsedFulltext.NamedOptions;

            // A fixed text value gives every surviving row the same relevance score.
            // Reject this degenerate branch regardless of how its index is selected.
            if (!extractEqualityColumns({b.ScoredColumn}).empty()) {
                return addError(TStringBuilder() << "FullTextScore column '" << b.ScoredColumn
                    << "' is fixed by an equality predicate in WHERE; it cannot be used for hybrid ranking");
            }

            if (indexOverride) {
                const TIndexDescription* idx = nullptr;
                for (const auto& cand : tableDesc.Metadata->Indexes) {
                    if (cand.Name == *indexOverride) {
                        idx = &cand;
                        break;
                    }
                }
                if (!idx) {
                    return addError(TStringBuilder() << "fulltext index '" << *indexOverride << "' was not found");
                }
                if (idx->State != TIndexDescription::EIndexState::Ready) {
                    return addError(TStringBuilder() << "fulltext index '" << *indexOverride << "' is not ready");
                }
                if (!isFulltextRelevanceIndex(*idx)) {
                    return addError(TStringBuilder() << "index '" << *indexOverride << "' is not a fulltext relevance index");
                }
                if (idx->KeyColumns.empty() || idx->KeyColumns.back() != b.ScoredColumn) {
                    return addError(TStringBuilder() << "fulltext index '" << *indexOverride
                        << "' is not built on the FullTextScore column '" << b.ScoredColumn << "'");
                }
                auto prefixColumns = extractPrefixColumns(*idx);
                if (!prefixColumns) {
                    return addError(TStringBuilder() << "prefixed fulltext index '" << *indexOverride
                        << "' requires equality predicates on every prefix column in WHERE");
                }
                b.IndexName = *indexOverride;
                b.PrefixColumns = std::move(*prefixColumns);
            } else {
                ui32 matches = 0;
                const TIndexDescription* unboundPrefixedIndex = nullptr;
                for (const auto& idx : tableDesc.Metadata->Indexes) {
                    if (idx.State == TIndexDescription::EIndexState::Ready
                        && isFulltextRelevanceIndex(idx)
                        && !idx.KeyColumns.empty() && idx.KeyColumns.back() == b.ScoredColumn)
                    {
                        auto prefixColumns = extractPrefixColumns(idx);
                        if (!prefixColumns) {
                            if (!unboundPrefixedIndex) {
                                unboundPrefixedIndex = &idx;
                            }
                            continue;
                        }
                        b.IndexName = idx.Name;
                        b.PrefixColumns = std::move(*prefixColumns);
                        ++matches;
                    }
                }
                if (matches == 0) {
                    if (unboundPrefixedIndex) {
                        return addError(TStringBuilder() << "prefixed fulltext index '" << unboundPrefixedIndex->Name
                            << "' requires equality predicates on every prefix column in WHERE");
                    }
                    return addError(TStringBuilder() << "no ready fulltext relevance index found on column '" << b.ScoredColumn << "'");
                }
                if (matches > 1) {
                    return addError(TStringBuilder() << "multiple fulltext relevance indexes match column '" << b.ScoredColumn
                        << "'; name it explicitly via an Indexes override");
                }
            }
        } else if (knnApply.IsValid() && !ftScore) {
            // ---- Vector (kmeans-tree) branch ----
            const auto knnUdf = knnApply.Cast().Callable().Cast<TCoUdf>();
            const auto knnMethodName = knnUdf.MethodName().Value();
            const bool isSimilarity = knnSimilarityMethods.contains(knnMethodName);
            b.Kind = isSimilarity ? EBranchKind::VectorSimilarity : EBranchKind::VectorDistance;
            b.IsSimilarity = isSimilarity;

            // The table column the Knn call ranks against: the Member referenced anywhere in the
            // expression. A nullable column wraps the Knn call in an automap FlatMap, so the Member can
            // live in the wider expression (as the FlatMap input), not inside the Knn apply itself.
            VisitExpr(arg, [&](const TExprNode::TPtr& n) {
                if (!b.ScoredColumn.empty()) {
                    return false;
                }
                if (auto member = TExprBase(n).Maybe<TCoMember>()) {
                    b.ScoredColumn = member.Cast().Name().StringValue();
                    return false;
                }
                return true;
            });
            if (b.ScoredColumn.empty()) {
                return addError(TStringBuilder() << "the Knn argument (" << branchId
                    << ") must reference a table column, e.g. Knn::CosineDistance(embedding, $target)");
            }

            auto checkVectorIndex = [&](const TIndexDescription& idx) -> TMaybe<TString> {
                if (!TIndexDescription::IsVectorIndex(idx.Type)) {
                    return TStringBuilder() << "index '" << idx.Name << "' is not a distributed vector index";
                }
                return Nothing();
            };

            if (indexOverride) {
                const TIndexDescription* idx = nullptr;
                for (const auto& cand : tableDesc.Metadata->Indexes) {
                    if (cand.Name == *indexOverride) {
                        idx = &cand;
                        break;
                    }
                }
                if (!idx) {
                    return addError(TStringBuilder() << "vector index '" << *indexOverride << "' was not found");
                }
                if (idx->State != TIndexDescription::EIndexState::Ready) {
                    return addError(TStringBuilder() << "vector index '" << *indexOverride << "' is not ready");
                }
                if (auto err = checkVectorIndex(*idx)) {
                    return addError(*err);
                }
                if (idx->KeyColumns.back() != b.ScoredColumn) {
                    return addError(TStringBuilder() << "vector index '" << *indexOverride
                        << "' is not built on the Knn distance column '" << b.ScoredColumn << "'");
                }
                TString expectedUsage;
                if (!IsVectorIndexMetricCompatible(*idx, knnMethodName, !b.IsSimilarity, &expectedUsage)) {
                    return addError(TStringBuilder() << "vector index '" << *indexOverride
                        << "' has an incompatible metric; expected " << expectedUsage);
                }
                auto prefixColumns = extractPrefixColumns(*idx);
                if (!prefixColumns) {
                    return addError(TStringBuilder() << "prefixed vector index '" << *indexOverride
                        << "' requires equality predicates on every prefix column in WHERE");
                }
                b.IndexName = *indexOverride;
                b.PrefixColumns = std::move(*prefixColumns);
            } else {
                ui32 matches = 0;
                const TIndexDescription* unboundPrefixedIndex = nullptr;
                for (const auto& idx : tableDesc.Metadata->Indexes) {
                    if (idx.State == TIndexDescription::EIndexState::Ready
                        && TIndexDescription::IsVectorIndex(idx.Type)
                        && idx.KeyColumns.back() == b.ScoredColumn
                        && IsVectorIndexMetricCompatible(idx, knnMethodName, !b.IsSimilarity))
                    {
                        auto prefixColumns = extractPrefixColumns(idx);
                        if (!prefixColumns) {
                            if (!unboundPrefixedIndex) {
                                unboundPrefixedIndex = &idx;
                            }
                            continue;
                        }
                        // Prefer the longest fully bound prefix; equally specific indexes remain ambiguous.
                        if (matches == 0 || prefixColumns->size() > b.PrefixColumns.size()) {
                            b.IndexName = idx.Name;
                            b.PrefixColumns = std::move(*prefixColumns);
                            matches = 1;
                        } else if (prefixColumns->size() == b.PrefixColumns.size()) {
                            ++matches;
                        }
                    }
                }
                if (matches == 0) {
                    if (unboundPrefixedIndex) {
                        return addError(TStringBuilder() << "prefixed vector index '" << unboundPrefixedIndex->Name
                            << "' requires equality predicates on every prefix column in WHERE");
                    }
                    return addError(TStringBuilder() << "no ready vector (kmeans-tree) index found on column '" << b.ScoredColumn << "'");
                }
                if (matches > 1) {
                    return addError(TStringBuilder() << "multiple vector indexes match column '" << b.ScoredColumn
                        << "'; name it explicitly via an Indexes override");
                }
            }
        } else {
            return addError(TStringBuilder() << branchId << " is neither a FullTextScore nor a Knn distance/similarity over a column, "
                "e.g. FullTextScore(text, query) or Knn::CosineDistance(embedding, $target)");
        }

        branches.push_back(std::move(b));
    }

    // ---------------------------------------------------------------------------------------------
    // Build the N index branches and fuse their per-document contributions.
    // ---------------------------------------------------------------------------------------------
    const auto pos = node.Pos();

    // The HybridRank sub-expressions reference the TopSort key-selector row argument; we rebind it to
    // each branch's own row when reusing those sub-expressions (which preserves the exact Knn shape,
    // automap wrapper and all, that the vector rewrite expects).
    const auto rowArg = top.KeySelectorLambda().Args().Arg(0).Ptr();

    const TString relevanceCol{NTableIndex::NFulltext::FullTextRelevanceColumn};
    const TString rrfCol = "__ydb_hybrid_rrf";

    auto pkMembers = [&](const TExprNode::TPtr& row) {
        TVector<TExprBase> members;
        members.reserve(pkColumns.size());
        for (const auto& column : pkColumns) {
            members.push_back(Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(column)
                .Value<TCoMember>()
                    .Struct(row)
                    .Name().Build(column)
                    .Build()
                .Done());
        }
        return members;
    };

    auto uint64Node = [&](ui64 v) {
        return ctx.Builder(pos).Callable("Uint64").Atom(0, ToString(v), TNodeFlags::Default).Seal().Build();
    };
    // Per-branch internal candidate limit: an explicit AS Limits override, otherwise LIMIT *
    // HybridSearchFactor (pragma, default 10) computed at optimize time. The fulltext ItemsLimit and the
    // vector TopLimit must be literals, so a non-literal (e.g. parameterised) LIMIT cannot be sized safely
    // -- a fixed fallback smaller than the runtime LIMIT would silently drop rows from the final TopSort --
    // unless every branch carries an explicit Limits override. Compute the shared fallback once and only
    // require a literal LIMIT if some branch needs it.
    const ui64 factor = kqpCtx.Config->HybridSearchFactor.Get().GetOrElse(10);
    TMaybe<ui64> sharedFallback;  // limitVal * factor; computed lazily
    auto branchLimit = [&](const TBranch& b) -> TMaybeNode<TExprBase> {
        if (b.LimitOverride) {
            return TExprBase(uint64Node(*b.LimitOverride));
        }
        if (!sharedFallback) {
            ui64 limitVal = 0;
            bool literalLimit = false;
            const auto& countNode = top.Count().Ref();
            if (countNode.IsCallable() && countNode.ChildrenSize() == 1 && countNode.Head().IsAtom()) {
                literalLimit = TryFromString<ui64>(countNode.Head().Content(), limitVal);
            }
            if (!literalLimit) {
                return {};  // signal: literal LIMIT required
            }
            sharedFallback = limitVal * factor;
        }
        return TExprBase(uint64Node(*sharedFallback));
    };

    const auto kConst = ctx.Builder(pos).Callable("Double").Atom(0, ToString(settings.K(kqpCtx)), TNodeFlags::Default).Seal().Build();

    const auto mainTableMeta = BuildTableMeta(*tableDesc.Metadata, pos, ctx);

    // ---- Build each branch's ordered candidate list { pk, scoreCol } ----
    for (auto& b : branches) {
        auto limitNode = branchLimit(b);
        if (!limitNode) {
            return addError("requires a literal LIMIT; for a parameterised LIMIT pass explicit per-branch "
                            "candidate counts via (... AS Limits)");
        }
        const auto branchN = limitNode.Cast().Ptr();

        if (b.Kind == EBranchKind::Fulltext) {
            // Fulltext relevance branch: top-N {pk, relevance} ordered by relevance DESC. Built directly
            // (as KqpSelectJsonIndex does for JSON) as a TKqlReadTableFullTextIndex returning
            // {pk, __ydb_full_text_relevance} ranked by relevance, capped at branchN via ItemsLimit.
            b.ScoreCol = relevanceCol;
            TVector<TString> ftColumns = pkColumns;
            ftColumns.push_back(relevanceCol);
            auto ftSettings = BuildFulltextNamedSettings(b.FulltextNamedOptions, ctx, pos);
            for (const auto& [column, value] : b.PrefixColumns) {
                ftSettings.push_back(Build<TCoNameValueTuple>(ctx, pos)
                    .Name().Build(TKqpReadTableFullTextIndexSettings::PrefixColumnSettingName)
                    .Value<TExprList>()
                        .Add<TCoAtom>().Value(column).Build()
                        .Add(TExprBase(value))
                    .Build()
                    .Done());
            }
            ftSettings.push_back(Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(TKqpReadTableFullTextIndexSettings::ItemsLimitSettingName)
                .Value(branchN)
                .Done());
            b.List = Build<TKqlReadTableFullTextIndex>(ctx, pos)
                .Table(mainTableMeta)
                .Index().Build(b.IndexName)
                .Columns(BuildKeyColumnsList(pos, ctx, ftColumns))
                .Query<TExprList>().Add(TExprBase(b.FulltextQuery)).Build()
                .QueryColumns(BuildKeyColumnsList(pos, ctx, TVector<TString>{b.ScoredColumn}))
                .Settings<TCoNameValueTupleList>().Add(ftSettings).Build()
                .Done().Ptr();
            // Raw ordered branch. RRF streams it through KqpStreamEnumerate (pushed into the branch's
            // single-partition stage by the PushStreamEnumerateToStage physical rule), so no TDqPrecompute
            // is needed; linear re-materializes it below (its ListMin/ListMax are whole-list aggregates).
        } else {
            // Vector branch: top-N {pk, score} ordered best-first (distance ASC, similarity DESC). Emitted
            // as a synthetic TopSort over the vector index read; RewriteTopSortOverIndexRead
            // (DoRewriteTopSortOverKMeansTree) lowers it into the kmeans-tree lookup chain. CanUseVectorIndex
            // matches the function + this sort direction against the index metric (e.g. cosine accepts
            // CosineDistance ASC or CosineSimilarity DESC). Each vector branch carries a unique synthetic
            // distance column so the branches never share schema (kept internal to this TopSort regardless).
            b.ScoreCol = TStringBuilder() << "__ydb_hybrid_distance_" << b.Index;
            TVector<TString> vecColumns = pkColumns;
            vecColumns.push_back(b.ScoredColumn);
            for (const auto& prefix : b.PrefixColumns) {
                if (!columnInList(vecColumns, prefix.first)) {
                    vecColumns.push_back(prefix.first);
                }
            }
            const auto vecRead = Build<TKqlReadTableIndexRanges>(ctx, pos)
                .Table(mainTableMeta)
                .Ranges<TCoVoid>().Build()
                .ExplainPrompt().Build()
                .Columns(BuildKeyColumnsList(pos, ctx, vecColumns))
                .Settings().Build()
                .Index().Build(b.IndexName)
                .Done().Ptr();

            const auto vecRowArg = ctx.NewArgument(pos, "vecRow");
            const auto distShared = ctx.ReplaceNode(TExprNode::TPtr(b.ScoreExpr), *rowArg, vecRowArg);
            TExprNode::TPtr vecFlatMapBody;
            if (b.PrefixColumns.empty()) {
                vecFlatMapBody = Build<TCoJust>(ctx, pos)
                    .Input<TCoAsStruct>()
                        .Add(pkMembers(vecRowArg))
                        .Add<TCoNameValueTuple>()
                            .Name().Build(b.ScoreCol)
                            .Value(distShared)
                            .Build()
                        .Build()
                    .Done().Ptr();
            } else {
                TExprNode::TListType prefixPredicates;
                prefixPredicates.reserve(b.PrefixColumns.size());
                for (const auto& [column, value] : b.PrefixColumns) {
                    prefixPredicates.push_back(ctx.Builder(pos)
                        .Callable("==")
                            .Callable(0, "Member").Add(0, vecRowArg).Atom(1, column).Seal()
                            .Add(1, value)
                        .Seal()
                        .Build());
                }
                const auto prefixCondition = prefixPredicates.size() == 1
                    ? prefixPredicates.front()
                    : ctx.NewCallable(pos, "And", std::move(prefixPredicates));
                const auto prefixPredicate = ctx.Builder(pos)
                    .Callable("Coalesce")
                        .Add(0, prefixCondition)
                        .Callable(1, "Bool").Atom(0, "false", TNodeFlags::Default).Seal()
                    .Seal()
                    .Build();
                vecFlatMapBody = Build<TCoOptionalIf>(ctx, pos)
                    .Predicate(prefixPredicate)
                    .Value<TCoAsStruct>()
                        .Add(pkMembers(vecRowArg))
                        .Add<TCoNameValueTuple>()
                            .Name().Build(b.ScoredColumn)
                            .Value<TCoMember>()
                                .Struct(vecRowArg)
                                .Name().Build(b.ScoredColumn)
                                .Build()
                            .Build()
                        .Add<TCoNameValueTuple>()
                            .Name().Build(b.ScoreCol)
                            .Value(distShared)
                            .Build()
                        .Build()
                    .Done().Ptr();
            }

            const auto vectorSortArg = ctx.NewArgument(pos, "r");
            const auto vectorSortExpr = b.PrefixColumns.empty()
                ? ctx.Builder(pos).Callable("Member").Add(0, vectorSortArg).Atom(1, b.ScoreCol).Seal().Build()
                : ctx.ReplaceNode(TExprNode::TPtr(b.ScoreExpr), *rowArg, vectorSortArg);
            b.List = ctx.Builder(pos)
                .Callable("TopSort")
                    .Callable(0, "FlatMap")
                        .Add(0, vecRead)
                        .Add(1, ctx.NewLambda(pos, ctx.NewArguments(pos, {vecRowArg}), TExprNode::TPtr(vecFlatMapBody)))
                    .Seal()
                    .Add(1, branchN)
                    .Callable(2, "Bool").Atom(0, b.IsSimilarity ? "false" : "true", TNodeFlags::Default).Seal()
                    .Add(3, ctx.NewLambda(pos, ctx.NewArguments(pos, {vectorSortArg}), TExprNode::TPtr(vectorSortExpr)))
                .Seal()
                .Build();
        }
    }

    // ---- Cross-branch fusion: reduce the per-branch candidate lists to one {pk..., __ydb_hybrid_rrf } score
    //      per distinct document (re-ranked below). A custom RankLambda/ScoreLambda assembles each document's
    //      per-branch value vector and applies the lambda to it; otherwise the built-in Mode (rrf/linear)
    //      sums an additive per-branch contribution grouped by primary key.
    TExprNode::TPtr fusedScored;
    if (const auto& customLambda = settings.CustomLambda()) {
        // Per branch, project a row carrying this branch's value in its own slot and NULL in every other slot,
        // so all branches share one schema and can be Extend-ed and grouped by the full primary key. A
        // null-ignoring min per slot then collapses each document to {pk..., slot_0? .. slot_{n-1}? } (a
        // pk occurs at most once per branch, so min just picks that branch's value). Finally we turn the
        // present values into a Dict<Int64,V> (branch index -> value; an absent branch has no entry, so
        // $x[i] is NULL in the lambda) and apply the lambda to get the score.
        //   RankLambda:  V = Int64;  value = the 1-based rank from KqpStreamEnumerate over the ordered branch
        //                stream (pushed into the branch's single-partition stage -- no TDqPrecompute needed).
        //   ScoreLambda: V = Double; value = the raw branch score (fulltext relevance or vector distance/
        //                similarity) read straight off the branch's score column.
        const bool isScore = settings.IsScoreLambda();
        const TStringBuf valType = isScore ? "Double" : "Int64";
        TVector<TString> slotCols(branches.size());
        for (size_t i = 0; i < branches.size(); ++i) {
            slotCols[i] = TStringBuilder() << (isScore ? "__ydb_hybrid_score_" : "__ydb_hybrid_rank_") << i;
        }
        // The slot type is Optional<V> in every branch: the active slot carries the value, the others NULL.
        // SafeCast to an *optional* target so the active slot is Optional<V> even when the source already is
        // exactly V (e.g. a fulltext relevance is Double, so a SafeCast to Double would be a non-optional
        // no-op and Extend would then reject the mismatched per-branch schemas).
        const auto optValType = ctx.Builder(pos)
            .Callable("OptionalType").Callable(0, "DataType").Atom(0, valType, TNodeFlags::Default).Seal().Seal()
            .Build();
        const auto nothingVal = ctx.Builder(pos).Callable("Nothing").Add(0, optValType).Seal().Build();

        TVector<TExprNode::TPtr> slotRows;
        slotRows.reserve(branches.size());
        for (const auto& b : branches) {
            const auto pArg = ctx.NewArgument(pos, "p");
            // RankLambda maps over KqpStreamEnumerate, whose element is a (rank, row) tuple; ScoreLambda maps
            // over the branch list directly, whose element is the row. branchRow is the row either way.
            const auto branchRow = isScore
                ? pArg
                : ctx.Builder(pos).Callable("Nth").Add(0, pArg).Atom(1, 1U).Seal().Build();
            const auto slotSource = isScore
                ? ctx.Builder(pos).Callable("Member").Add(0, branchRow).Atom(1, b.ScoreCol).Seal().Build()
                : ctx.Builder(pos).Callable("Nth").Add(0, pArg).Atom(1, 0U).Seal().Build();
            const auto slotVal = ctx.Builder(pos)
                .Callable("SafeCast").Add(0, slotSource).Add(1, optValType).Seal()
                .Build();
            auto members = pkMembers(branchRow);
            for (size_t j = 0; j < slotCols.size(); ++j) {
                members.push_back(Build<TCoNameValueTuple>(ctx, pos)
                    .Name().Build(slotCols[j])
                    .Value(j == b.Index ? slotVal : nothingVal)
                    .Done());
            }
            const auto source = isScore
                ? b.List
                : ctx.Builder(pos).Callable("KqpStreamEnumerate").Add(0, b.List).Seal().Build();
            slotRows.push_back(Build<TCoMap>(ctx, pos)
                .Input(source)
                .Lambda()
                    .Args({pArg})
                    .Body<TCoAsStruct>()
                        .Add(members)
                        .Build()
                    .Build()
                .Done().Ptr());
        }

        const auto rankInput = slotRows.size() == 1
            ? slotRows[0]
            : ctx.NewCallable(pos, "Extend", TExprNode::TListType(slotRows.begin(), slotRows.end()));

        // Group by pk, taking the (null-ignoring) min of each per-branch slot to assemble the value vector.
        TExprNode::TListType handlers;
        handlers.reserve(slotCols.size());
        for (const auto& rc : slotCols) {
            handlers.push_back(ctx.Builder(pos)
                .List()
                    .Atom(0, rc)
                    .Callable(1, "AggApply")
                        .Atom(0, "min")
                        .Callable(1, "ListItemType").Callable(0, "TypeOf").Add(0, rankInput).Seal().Seal()
                        .Lambda(2).Param("row").Callable("Member").Arg(0, "row").Atom(1, rc).Seal().Seal()
                    .Seal()
                .Seal().Build());
        }
        const auto aggregated = ctx.Builder(pos)
            .Callable("Aggregate")
                .Add(0, rankInput)
                .Add(1, BuildKeyColumnsList(pos, ctx, pkColumns).Ptr())
                .Add(2, ctx.NewList(pos, std::move(handlers)))
                .List(3).Seal()
            .Seal().Build();

        // Build { pk, __ydb_hybrid_rrf } where the score = lambda(Dict<Int64,V>(branch index -> value)).
        const auto rArg = ctx.NewArgument(pos, "r");
        TExprNode::TListType optEntries;
        optEntries.reserve(slotCols.size());
        for (size_t j = 0; j < slotCols.size(); ++j) {
            const auto vArg = ctx.NewArgument(pos, "v");
            const auto pair = ctx.Builder(pos).List()
                .Callable(0, "Int64").Atom(0, ToString(j), TNodeFlags::Default).Seal()
                .Add(1, vArg)
                .Seal().Build();
            // Map over the Optional<V> slot: present -> Just((j, value)); absent -> Nothing (dropped below).
            optEntries.push_back(ctx.Builder(pos)
                .Callable("Map")
                    .Callable(0, "Member").Add(0, rArg).Atom(1, slotCols[j]).Seal()
                    .Add(1, ctx.NewLambda(pos, ctx.NewArguments(pos, {vArg}), TExprNode::TPtr(pair)))
                .Seal().Build());
        }
        const auto ranksDict = ctx.Builder(pos)
            .Callable("ToDict")
                .Callable(0, "ListNotNull")
                    .Add(0, ctx.NewCallable(pos, "AsList", std::move(optEntries)))
                .Seal()
                .Lambda(1).Param("e").Callable("Nth").Arg(0, "e").Atom(1, 0U).Seal().Seal()
                .Lambda(2).Param("e").Callable("Nth").Arg(0, "e").Atom(1, 1U).Seal().Seal()
                .List(3)
                    .Atom(0, "Hashed", TNodeFlags::Default)
                    .Atom(1, "One", TNodeFlags::Default)
                .Seal()
            .Seal().Build();
        // Inline the user's fusion lambda over the value dict (substituting its argument -> ranksDict) rather
        // than wrapping it in an Apply callable: a fully type-annotated lambda node carries its body's type
        // (Double here), so Apply would reject it as "not a callable". The inlined body is then coalesced
        // to a plain Double (a NULL/failed cast sorts last).
        const auto applied = ctx.Builder(pos)
            .Apply(customLambda)
                .With(0, ranksDict)
            .Seal().Build();
        const auto score = ctx.Builder(pos)
            .Callable("Coalesce")
                .Callable(0, "SafeCast")
                    .Add(0, applied)
                    .Callable(1, "DataType").Atom(0, "Double", TNodeFlags::Default).Seal()
                .Seal()
                .Callable(1, "Double").Atom(0, "0", TNodeFlags::Default).Seal()
            .Seal().Build();
        fusedScored = Build<TCoMap>(ctx, pos)
            .Input(aggregated)
            .Lambda()
                .Args({rArg})
                .Body<TCoAsStruct>()
                    .Add(pkMembers(rArg))
                    .Add<TCoNameValueTuple>()
                        .Name().Build(rrfCol)
                        .Value(score)
                        .Build()
                    .Build()
                .Build()
            .Done().Ptr();
    } else {
        // ---- Built-in Mode: each branch emits a per-row weighted contribution; we then SUM the contributions
        //      grouped by primary key. A document absent from a branch simply has no contribution row
        //      there (so it contributes 0 -- no penalty-rank sentinel needed), and the cross-branch fusion
        //      is a single additive group-by-pk Aggregate rather than a per-candidate dict join. Each
        //      branch's contribution reuses the HybridSearch UDF with single-element lists:
        //        RRF:    w / (k + rank)         = HybridSearch.RRF([rank], [w], k)
        //        linear: w * normalize(score)   = HybridSearch.LinearFuse([score], [min], [max], [w], [isSim], norm)
        const auto emptyStruct = ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{});
        const auto emptyTuple = ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{});

        // Linear-only normalization flag, passed to the contribution UDF as a constant.
        const auto normConst = ctx.Builder(pos).Callable("Bool").Atom(0, settings.Normalize() ? "true" : "false", TNodeFlags::Default).Seal().Build();
        auto doubleConst = [&](double v) {
            return ctx.Builder(pos).Callable("Double").Atom(0, ToString(v), TNodeFlags::Default).Seal().Build();
        };
        auto boolConst = [&](bool v) {
            return ctx.Builder(pos).Callable("Bool").Atom(0, v ? "true" : "false", TNodeFlags::Default).Seal().Build();
        };

        const TString contribCol = "__ydb_hybrid_contrib";

        // One per-branch contribution list { pk, __ydb_hybrid_contrib }, in branch order.
        TVector<TExprNode::TPtr> branchContribs;
        branchContribs.reserve(branches.size());
        auto asList1 = [&](const TExprNode::TPtr& v) {
            return ctx.Builder(pos).Callable("AsList").Add(0, v).Seal().Build();
        };
        if (settings.Mode() == "linear") {
            // A score field of a row, cast to a (non-optional) Double.
            auto castDouble = [&](const TExprNode::TPtr& itArg, const TString& col) {
                return ctx.Builder(pos)
                    .Callable("Coalesce")
                        .Callable(0, "SafeCast")
                            .Callable(0, "Member").Add(0, itArg).Atom(1, col).Seal()
                            .Callable(1, "DataType").Atom(0, "Double", TNodeFlags::Default).Seal()
                        .Seal()
                        .Callable(1, "Double").Atom(0, "0", TNodeFlags::Default).Seal()
                    .Seal().Build();
            };
            // min/max of a branch's scores across the candidate set (a scalar; loop-invariant per branch).
            auto minMaxOf = [&](const TExprNode::TPtr& list, const TString& col, const char* op) {
                const auto mArg = ctx.NewArgument(pos, "it");
                const auto mapped = ctx.Builder(pos).Callable("Map").Add(0, list)
                    .Add(1, ctx.NewLambda(pos, ctx.NewArguments(pos, {mArg}), castDouble(mArg, col)))
                    .Seal().Build();
                return ctx.Builder(pos)
                    .Callable("Coalesce")
                        .Callable(0, op).Add(0, mapped).Seal()
                        .Callable(1, "Double").Atom(0, "0", TNodeFlags::Default).Seal()
                    .Seal().Build();
            };
            // LinearFuse contribution UDF type: [List<Double> x4, List<Bool>, Bool] -> Double.
            const auto doubleListType = ctx.MakeType<TListExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Double));
            const auto boolListType = ctx.MakeType<TListExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Bool));
            const auto linUdfType = ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
                ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
                    doubleListType, doubleListType, doubleListType, doubleListType, boolListType,
                    ctx.MakeType<TDataExprType>(EDataSlot::Bool),
                }),
                emptyStruct, emptyTuple,
            });
            const auto linUdf = Build<TCoUdf>(ctx, pos)
                .MethodName().Build("HybridSearch.LinearFuse")
                .RunConfigValue<TCoVoid>().Build()
                .UserType(ExpandType(pos, *linUdfType, ctx))
                .Done().Ptr();
            // { pk, w * normalize(score) } for one branch (the UDF does the min-max + distance/similarity math;
            // a single-element list per argument computes just this branch's contribution).
            auto buildContribs = [&](const TExprNode::TPtr& list, const TString& scoreCol,
                                     const TExprNode::TPtr& weight, const TExprNode::TPtr& simConst) {
                const auto branchMin = minMaxOf(list, scoreCol, "ListMin");
                const auto branchMax = minMaxOf(list, scoreCol, "ListMax");
                const auto contribRowArg = ctx.NewArgument(pos, "r");
                const auto contrib = ctx.Builder(pos)
                    .Callable("Apply")
                        .Add(0, linUdf)
                        .Add(1, asList1(castDouble(contribRowArg, scoreCol)))
                        .Add(2, asList1(branchMin))
                        .Add(3, asList1(branchMax))
                        .Add(4, asList1(weight))
                        .Add(5, asList1(simConst))
                        .Add(6, normConst)
                    .Seal().Build();
                return Build<TCoMap>(ctx, pos)
                    .Input(list)
                    .Lambda()
                        .Args({contribRowArg})
                        .Body<TCoAsStruct>()
                            .Add(pkMembers(contribRowArg))
                            .Add<TCoNameValueTuple>()
                                .Name().Build(contribCol)
                                .Value(contrib)
                                .Build()
                            .Build()
                        .Build()
                    .Done().Ptr();
            };
            for (const auto& b : branches) {
                // Linear normalization needs per-branch min/max (whole-list aggregates), so materialize each branch.
                const auto mat = Build<TDqPrecompute>(ctx, pos).Input(TExprBase(b.List)).Done().Ptr();
                branchContribs.push_back(buildContribs(mat, b.ScoreCol, doubleConst(b.Weight), boolConst(b.IsSimilarity)));
            }
        } else {
            // RRF: rank = 1-based position in the (already-sorted) branch; contribution = w / (k + rank).
            const auto uint64ListType = ctx.MakeType<TListExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Uint64));
            const auto doubleListType = ctx.MakeType<TListExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Double));
            const auto rrfUdfType = ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
                ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{
                    uint64ListType,
                    doubleListType,
                    ctx.MakeType<TDataExprType>(EDataSlot::Double),
                }),
                emptyStruct, emptyTuple,
            });
            const auto rrfUdf = Build<TCoUdf>(ctx, pos)
                .MethodName().Build("HybridSearch.RRF")
                .RunConfigValue<TCoVoid>().Build()
                .UserType(ExpandType(pos, *rrfUdfType, ctx))
                .Done().Ptr();
            // { pk, w / (k + rank) } for one branch.
            auto buildContribs = [&](const TExprNode::TPtr& list, const TExprNode::TPtr& weight) {
                const auto pArg = ctx.NewArgument(pos, "p");
                const auto rankList = ctx.Builder(pos).Callable("AsList")
                    .Callable(0, "Nth").Add(0, pArg).Atom(1, 0U).Seal()
                    .Seal().Build();
                const auto contrib = ctx.Builder(pos)
                    .Callable("Apply")
                        .Add(0, rrfUdf)
                        .Add(1, rankList)
                        .Add(2, asList1(weight))
                        .Add(3, kConst)
                    .Seal().Build();
                const auto branchRow = ctx.Builder(pos).Callable("Nth")
                    .Add(0, pArg).Atom(1, 1U).Seal().Build();
                // KqpStreamEnumerate assigns the 1-based rank over the ordered branch *stream*; the
                // PushStreamEnumerateToStage physical rule later pushes it into the branch's single-partition
                // stage, so the branch need not be materialized via TDqPrecompute first.
                return Build<TCoMap>(ctx, pos)
                    .Input<TKqpStreamEnumerate>()
                        .Input(list)
                        .Build()
                    .Lambda()
                        .Args({pArg})
                        .Body<TCoAsStruct>()
                            .Add(pkMembers(branchRow))
                            .Add<TCoNameValueTuple>()
                                .Name().Build(contribCol)
                                .Value(contrib)
                                .Build()
                            .Build()
                        .Build()
                    .Done().Ptr();
            };
            for (const auto& b : branches) {
                branchContribs.push_back(buildContribs(b.List, doubleConst(b.Weight)));
            }
        }

        // Cross-branch fusion: SUM the per-branch contributions grouped by primary key, giving
        // { pk, __ydb_hybrid_rrf } per distinct candidate. Sum is typed Optional<Double>; coalesce it to a
        // plain Double.
        // The per-branch {pk, contrib} streams are simply Extend-ed together and fed straight into the
        // Aggregate. The grouped SUM lowers to a distributed hash-combine pipeline
        // (DqPhyHashCombine -> DqCnHashShuffle by pk -> final DqPhyHashCombine): the shuffle routes every row
        // for a given pk to the same partition, so all of a candidate's contributions are summed together
        // regardless of which branch (or when) they arrive.
        const auto fusedInput = branchContribs.size() == 1
            ? branchContribs[0]
            : ctx.NewCallable(pos, "Extend", TExprNode::TListType(branchContribs.begin(), branchContribs.end()));
        const auto aggregated = ctx.Builder(pos)
            .Callable("Aggregate")
                .Add(0, fusedInput)
                .Add(1, BuildKeyColumnsList(pos, ctx, pkColumns).Ptr()) // group keys
                .List(2) // handlers
                    .List(0)
                        .Atom(0, rrfCol)
                        .Callable(1, "AggApply")
                            .Atom(0, "sum")
                            .Callable(1, "ListItemType")
                                .Callable(0, "TypeOf").Add(0, fusedInput).Seal()
                            .Seal()
                            .Lambda(2).Param("row")
                                .Callable("Member").Arg(0, "row").Atom(1, contribCol).Seal()
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .List(3).Seal() // settings
            .Seal()
            .Build();
        const auto aggRowArg = ctx.NewArgument(pos, "r");
        fusedScored = Build<TCoMap>(ctx, pos)
            .Input(aggregated)
            .Lambda()
                .Args({aggRowArg})
                .Body<TCoAsStruct>()
                    .Add(pkMembers(aggRowArg))
                    .Add<TCoNameValueTuple>()
                        .Name().Build(rrfCol)
                        .Value<TCoCoalesce>()
                            .Predicate<TCoMember>()
                                .Struct(aggRowArg)
                                .Name().Build(rrfCol)
                                .Build()
                            .Value<TCoDouble>()
                                .Literal().Build("0")
                                .Build()
                            .Build()
                        .Build()
                    .Build()
                .Build()
            .Done().Ptr();
    }

    // ---- Look up the main table by the fused candidate keys, carrying the RRF score through ----
    // A LookupJoinRows stream lookup joins the {pk, rrf} stream against the main table by its full
    // primary key and emits a tuple (leftRow, Optional<mainRow>, _) per candidate. This carries the
    // synthetic rrf score (a left column) through the lookup, so the score does not have to be re-joined
    // afterwards via a dict. It also lets fusedScored feed the lookup directly -- it is consumed exactly
    // once here, so no TDqPrecompute is needed for it. (The left input here is the aggregate's already-
    // merged one-row-per-pk output.)
    const auto lookupRowArg = ctx.NewArgument(pos, "r");
    const auto lookupInput = Build<TCoMap>(ctx, pos)
        .Input(fusedScored)
        .Lambda()
            .Args({lookupRowArg})
            .Body<TExprList>()
                .Add(lookupRowArg)
                .Add<TCoJust>()
                    .Input<TCoAsStruct>()
                        .Add(pkMembers(lookupRowArg))
                        .Build()
                    .Build()
                .Build()
            .Build()
        .Done().Ptr();

    const auto mainColumns = MergeColumns(read.Columns(), pkColumns, ctx);

    TKqpStreamLookupSettings lookupSettings;
    lookupSettings.Strategy = EStreamLookupStrategyType::LookupJoinRows;
    lookupSettings.AllowNullKeysPrefixSize = pkColumns.size();
    const auto joined = Build<TKqlStreamLookupTable>(ctx, pos)
        .Table(mainTableMeta)
        .LookupKeys(TExprBase(lookupInput))
        .Columns(mainColumns)
        .Settings(lookupSettings.BuildNode(ctx, pos))
        .Done().Ptr();

    // ---- Re-apply WHERE, attach the carried RRF, re-rank by RRF DESC, take LIMIT, project ----
    // joined emits (leftRow {pk, rrf}, Optional<mainRow>, _). Unwrap the main row, re-apply the original
    // WHERE on it, and graft the rrf score (read straight off the left row -- always present, no dict
    // lookup and no coalesce-to-0 needed).
    const auto joinArg = ctx.NewArgument(pos, "j");
    const auto mrowArg = ctx.NewArgument(pos, "mrow");
    const auto predOverMrow = origPred
        ? ctx.ReplaceNode(TExprNode::TPtr(origPred), *origArg, mrowArg)
        : ctx.Builder(pos).Callable("Bool").Atom(0, "true", TNodeFlags::Default).Seal().Build();
    const auto rrfForMrow = ctx.Builder(pos)
        .Callable("Member")
            .Callable(0, "Nth").Add(0, joinArg).Atom(1, 0U).Seal()    // leftRow {pk, rrf}
            .Atom(1, rrfCol)
        .Seal()
        .Build();
    const auto augBody = ctx.Builder(pos)
        .Callable("OptionalIf")
            .Add(0, predOverMrow)
            .Callable(1, "AddMember")
                .Add(0, mrowArg)
                .Atom(1, rrfCol)
                .Add(2, rrfForMrow)
            .Seal()
        .Seal()
        .Build();
    // For each join tuple, unwrap Optional<mainRow> (element 1) and apply the augment lambda to the present
    // main row.
    const auto perJoinBody = ctx.Builder(pos)
        .Callable("FlatMap")
            .Callable(0, "Nth").Add(0, joinArg).Atom(1, 1U).Seal()
            .Add(1, ctx.NewLambda(pos, ctx.NewArguments(pos, {mrowArg}), TExprNode::TPtr(augBody)))
        .Seal()
        .Build();
    const auto augmented = ctx.Builder(pos)
        .Callable("FlatMap")
            .Add(0, joined)
            .Add(1, ctx.NewLambda(pos, ctx.NewArguments(pos, {joinArg}), TExprNode::TPtr(perJoinBody)))
        .Seal()
        .Build();

    const auto frArg = ctx.NewArgument(pos, "fr");
    TExprNode::TPtr projOverFr;
    if (origProj) {
        projOverFr = ctx.ReplaceNode(TExprNode::TPtr(origProj), *origArg, frArg);
    } else {
        // No explicit projection: emit the read's columns (dropping the synthetic RRF field).
        TExprNode::TListType members;
        for (const auto& col : read.Columns()) {
            members.push_back(ctx.Builder(pos)
                .List()
                    .Atom(0, col.Value())
                    .Callable(1, "Member").Add(0, frArg).Atom(1, col.Value()).Seal()
                .Seal()
                .Build());
        }
        projOverFr = ctx.NewCallable(pos, "AsStruct", std::move(members));
    }
    const auto result = ctx.Builder(pos)
        .Callable("OrderedMap")
            .Callable(0, "TopSort")
                .Add(0, augmented)
                .Add(1, top.Count().Ptr())
                .Callable(2, "Bool").Atom(0, "false", TNodeFlags::Default).Seal()
                .Lambda(3).Param("r").Callable("Member").Arg(0, "r").Atom(1, rrfCol).Seal().Seal()
            .Seal()
            .Add(1, ctx.NewLambda(pos, ctx.NewArguments(pos, {frArg}), TExprNode::TPtr(projOverFr)))
        .Seal()
        .Build();

    return TExprBase(result);
}

// The index and main table have same number of rows, so we can push a copy of TCoTopSort or TCoTake
// through TKqlLookupTable.
// The simplest way is to match TopSort or Take over TKqlReadTableIndex.
// Additionally if there is TopSort or Take over filter, and filter depends only on columns available in index,
// we also push copy of filter through TKqlLookupTable.
TMaybeNode<TExprBase> KqpRewriteTopSortOverIndexRead(const TExprBase& node, TExprContext& ctx, TTypeAnnotationContext& typesCtx,
                                        const TKqpOptimizeContext& kqpCtx, const TParentsMap& parentsMap) {
    if (!node.Maybe<TCoTopBase>()) {
        return node;
    }

    const auto topBase = node.Maybe<TCoTopBase>().Cast();

    auto maybeFlatMap = topBase.Input().Maybe<TCoFlatMap>();
    TExprBase input = maybeFlatMap ? maybeFlatMap.Cast().Input() : topBase.Input();

    if (auto readTableIndex = TReadMatch::MatchSyncVectorKMeansTreeRead(input, kqpCtx)) {
        const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, readTableIndex.Table().Path());
        const auto indexName = readTableIndex.Index().Value();
        auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(indexName);
        YQL_ENSURE(TIndexDescription::IsVectorIndex(indexDesc->Type));

        auto reject = [&] (std::string_view because) {
            auto message = TStringBuilder{} << "Given predicate is not suitable for used index: "
                << indexName << ", because " << because << ", node dump:\n" << node.Ref().Dump();
            TIssue issue{ctx.GetPosition(readTableIndex.Pos()), message};
            SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_WRONG_INDEX_USAGE, issue);
            ctx.AddWarning(issue);
            return node;
        };
        const bool hnsw = indexDesc->Type == TIndexDescription::EType::GlobalSyncHnsw;
        auto rejectHnsw = [&](TString message) -> TMaybeNode<TExprBase> {
            auto issue = TIssue(ctx.GetPosition(readTableIndex.Pos()), std::move(message));
            SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_BAD_REQUEST, issue);
            ctx.AddError(issue);
            return {};
        };
        auto extractTarget = [&](const TExprBase& args, const TExprBase& body) {
            TNodeOnNodeOwnedMap replaces;
            TExprNode::TPtr target;
            LevelLambdaFrom(*indexDesc, ctx, readTableIndex.Pos(), replaces, args, body, target);
            return target;
        };
        auto lambdaArgs = topBase.KeySelectorLambda().Args();
        auto lambdaBody = topBase.KeySelectorLambda().Body();
        TString error;
        bool canUseVectorIndex = CanUseVectorIndex(*indexDesc, lambdaArgs, lambdaBody, topBase, error);
        if (indexDesc->KeyColumns.size() > 1) {
            if (!canUseVectorIndex) {
                return reject(TStringBuilder() << "sorting must contain distance: "
                    << error << ", reference distance from projection not supported yet");
            }
            const auto conditional = maybeFlatMap.Lambda().Body().Maybe<TCoOptionalIf>();
            if (!conditional) {
                return reject("only simple conditions supported for now");
            }
            if (hnsw) {
                const auto& keys = indexDesc->KeyColumns;
                const auto& filter = maybeFlatMap.Cast().Lambda();
                if (!CheckRowMembers(conditional.Cast().Predicate().Ptr(), filter.Args().Arg(0).Raw(),
                    [&](const TCoMember& member) {
                        return std::find(keys.begin(), keys.end() - 1, member.Name().Value()) != keys.end() - 1;
                    })) {
                    return rejectHnsw("Prefixed HNSW search supports predicates on index prefix columns only");
                }
                const bool usesOriginalEmbedding = PreservesVectorSortColumn(maybeFlatMap, keys.back());
                const auto operands = MatchHnswDistanceOperands(lambdaBody, lambdaArgs, keys.back());
                TNodeOnNodeOwnedMap replaces;
                TExprNode::TPtr target;
                const auto levelLambda = LevelLambdaFrom(*indexDesc, ctx, readTableIndex.Pos(), replaces,
                    lambdaArgs, lambdaBody, target);
                const bool scalarTarget = target && !HasFreeArguments(target);
                const bool canPushDown = usesOriginalEmbedding && scalarTarget && !operands.HasNullableGuard;
                if (!canPushDown || IsFrozenHnsw(*indexDesc)) {
                    const auto& posting = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable->Next->Name);
                    const auto columns = GetPrefixedVectorReadColumns(readTableIndex, *indexDesc, filter, conditional.Cast(), ctx);
                    if (!canPushDown || !CheckIndexCovering(columns, posting.Metadata)) {
                        const auto& level = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable->Name);
                        const auto& prefix = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable->Next->Next->Name);
                        const bool coveredByIndex = canPushDown && AllOf(columns, [&](const TCoAtom& column) {
                            return posting.Metadata->Columns.contains(column.StringValue())
                                || prefix.Metadata->Columns.contains(column.StringValue());
                        });
                        return RewritePrefixedHnswWithStoredPrefix(readTableIndex, maybeFlatMap.Cast(), conditional.Cast(),
                            topBase, usesOriginalEmbedding && scalarTarget ? target : nullptr, levelLambda,
                            *indexDesc, tableDesc, level, posting, prefix, coveredByIndex, ctx, typesCtx, kqpCtx);
                    }
                }
            }
            if (!hnsw) {
                const auto target = extractTarget(lambdaArgs, lambdaBody);
                if (!target || HasFreeArguments(target)) {
                    return reject("prefixed vector search requires a row-independent target vector");
                }
            }
            if (kqpCtx.Config->GetEnableVectorSearchActor()) {
                return DoRewriteTopSortOverPrefixedKMeansTreeToVectorSearch(readTableIndex, maybeFlatMap.Cast(), lambdaArgs, lambdaBody, topBase,
                                                                            ctx, kqpCtx, *indexDesc, *implTable);
            }
            return DoRewriteTopSortOverPrefixedKMeansTree(readTableIndex, maybeFlatMap.Cast(), lambdaArgs, lambdaBody, topBase,
                                                          ctx, typesCtx, kqpCtx, tableDesc, *indexDesc, *implTable);
        }
        if (!canUseVectorIndex) {
            auto argument = lambdaBody.Maybe<TCoMember>().Struct().Maybe<TCoArgument>();
            if (!argument) {
                return reject(TStringBuilder() << "sorting must contain distance: " << error);
            }
            const auto body = maybeFlatMap.Lambda().Body();
            auto asStruct = body.Maybe<TCoJust>().Input().Maybe<TCoAsStruct>();
            if (!asStruct && indexDesc->Type == TIndexDescription::EType::GlobalSyncHnsw) {
                asStruct = body.Maybe<TCoOptionalIf>().Value().Maybe<TCoAsStruct>();
            }
            if (!asStruct) {
                return reject("only simple projection with distance referenced in sorting supported for now");
            }

            // TODO(mbkkt) I think variable name shouldn't matter, and I only need to check that result of FlatMap
            // used as argument for member access in top lambda. The name should be same, and it's same in the tests
            // and was same in real world, but for some reason recently it starts to fail in real-world, so I comment it out
            // const auto argumentName = argument.Cast().Name();
            // if (absl::c_none_of(maybeFlatMap.Cast().Lambda().Args(),
            //         [&](const TCoArgument& argument) { return argumentName == argument.Name(); })) {
            //     return reject("...");
            // }

            const auto memberName = lambdaBody.Cast<TCoMember>().Name().Value();
            for (const auto& arg : asStruct.Cast().Args()) {
                if (!arg->IsList()) {
                    continue;
                }
                auto argChildren = arg->Children();
                if (argChildren.size() != 2) {
                    continue;
                }
                auto atom = TExprBase{argChildren[0].Get()}.Maybe<TCoAtom>();
                if (!atom || atom.Cast().Value() != memberName) {
                    continue;
                }
                lambdaBody = TExprBase{argChildren[1]};
                lambdaArgs = maybeFlatMap.Cast().Lambda().Args();
                canUseVectorIndex = CanUseVectorIndex(*indexDesc, lambdaArgs, lambdaBody, topBase, error);
                break;
            }
            if (!canUseVectorIndex) {
                return reject(TStringBuilder() << "projection or sorting must contain distance: " << error);
            }
        }
        const bool changesCardinality = maybeFlatMap && !maybeFlatMap.Cast().Lambda().Body().Maybe<TCoJust>();
        const auto* posting = hnsw ? &kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable->Next->Name) : nullptr;
        const auto target = extractTarget(lambdaArgs, lambdaBody);
        if (!hnsw && (!target || HasFreeArguments(target))) {
            return reject("vector search requires a row-independent target vector");
        }
        const bool usesOriginalEmbedding = lambdaArgs.Raw() != topBase.KeySelectorLambda().Args().Raw()
            || PreservesVectorSortColumn(maybeFlatMap, indexDesc->KeyColumns.back());
        const bool hasNullableGuard = hnsw && MatchHnswDistanceOperands(
            lambdaBody, lambdaArgs, indexDesc->KeyColumns.back()).HasNullableGuard;
        if (hnsw && (changesCardinality || !usesOriginalEmbedding || !target || HasFreeArguments(target) || hasNullableGuard
                || (IsFrozenHnsw(*indexDesc) && !CheckIndexCovering(readTableIndex.Columns(), posting->Metadata)))) {
            if (!readTableIndex.FullScan()) {
                return rejectHnsw("Exact HNSW search requires a full index scan");
            }
            return RewriteFilteredHnswScan(readTableIndex, maybeFlatMap, target, usesOriginalEmbedding, topBase, ctx,
                tableDesc, *posting, *indexDesc);
        }
        // Unprefixed HNSW uses the actor's all-partition search;
        // the legacy lookup chain only implements k-means cluster traversal.
        if (kqpCtx.Config->GetEnableVectorSearchActor()
                || indexDesc->Type == TIndexDescription::EType::GlobalSyncHnsw) {
            return DoRewriteTopSortOverKMeansTreeToVectorSearch(readTableIndex, maybeFlatMap, lambdaArgs, lambdaBody, topBase,
                                                                ctx, kqpCtx, *indexDesc, posting ? posting->Metadata.Get() : nullptr);
        }
        return DoRewriteTopSortOverKMeansTree(readTableIndex, maybeFlatMap, lambdaArgs, lambdaBody, topBase,
                                              ctx, kqpCtx, tableDesc, *indexDesc, *implTable);
    }

    auto readTableIndex = TReadMatch::MatchIndexedRead(input, kqpCtx);
    if (!readTableIndex)
        return node;

    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, readTableIndex.Table().Path());
    const auto indexName = readTableIndex.Index().Value();
    auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(indexName);

    const auto& implTableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable->Name);
    YQL_ENSURE(implTableDesc.Metadata->Name.EndsWith(NTableIndex::ImplTable));

    TVector<TString> extraColumns;

    bool hasResidual = false;
    if (maybeFlatMap && !CanPushFlatMap(maybeFlatMap.Cast(), implTableDesc, parentsMap, extraColumns, hasResidual))
        return node;

    if (!CanPushTopSort(topBase, implTableDesc, &extraColumns)) {
        return node;
    }

    bool needSort = node.Maybe<TCoTopSort>() && !IsKeySelectorPkPrefix(topBase.KeySelectorLambda(), implTableDesc);

    auto filter = [&](const TExprBase& in) mutable {
        auto sortInput = in;

        if (maybeFlatMap)
        {
            sortInput = Build<TCoFlatMap>(ctx, node.Pos())
                .Input(in)
                .Lambda(ctx.DeepCopyLambda(maybeFlatMap.Lambda().Ref()))
                .Done();
        }

        auto newTop = Build<TCoTopBase>(ctx, node.Pos())
            .CallableName(needSort ? TCoTopSort::CallableName() : TCoTop::CallableName())
            .Input(sortInput)
            .KeySelectorLambda(ctx.DeepCopyLambda(topBase.KeySelectorLambda().Ref()))
            .SortDirections(topBase.SortDirections())
            .Count(topBase.Count())
            .Done();

        return TExprBase(newTop);
    };

    auto lookup = DoRewriteIndexRead(readTableIndex, ctx, tableDesc, implTable,
        extraColumns, filter);

    if (!lookup.Maybe<TKqlStreamLookupTable>()) {
        return node;
    }

    return Build<TCoTopBase>(ctx, node.Pos())
        .CallableName(node.Ref().Content())
        .Input(lookup)
        .KeySelectorLambda(ctx.DeepCopyLambda(topBase.KeySelectorLambda().Ref()))
        .SortDirections(topBase.SortDirections())
        .Count(topBase.Count())
        .Done();
}

TExprBase KqpRewriteFlatMapOverIndexRead(const TExprBase& node, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx,
    const TParentsMap& parentsMap)
{
    if (!node.Maybe<TCoFlatMap>()) {
        return node;
    }

    auto flatMap = node.Cast<TCoFlatMap>();

    auto read = TReadMatch::MatchIndexedRead(flatMap.Input(), kqpCtx);
    if (!read) {
        return node;
    }

    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
    const auto indexName = read.Index().Value();
    auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(indexName);
    if (TIndexDescription::IsVectorIndex(indexDesc->Type)) {
        // TODO(mbkkt) some warning?
        return node;
    }
    const auto& implTableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable->Name);

    TVector<TString> extraColumns;
    bool hasResidual = true;
    if (!CanPushFlatMap(flatMap, implTableDesc, parentsMap, extraColumns, hasResidual))
        return node;

    auto filter = [&](const TExprBase& in) mutable {
        if (!hasResidual) {
            return Build<TCoFlatMap>(ctx, node.Pos())
                .Input(in)
                .Lambda(ctx.DeepCopyLambda(flatMap.Lambda().Ref()))
                .Done();
        } else {
            TNodeOnNodeOwnedMap replaces;
            YQL_ENSURE(flatMap.Lambda().Body().Maybe<TCoConditionalValueBase>());
            replaces.emplace(flatMap.Lambda().Body().Maybe<TCoConditionalValueBase>().Value().Raw(), flatMap.Lambda().Args().Arg(0).Ptr());

            auto newLambdaBody = TCoLambda{ctx.NewLambda(
                flatMap.Lambda().Pos(),
                std::move(flatMap.Lambda().Args().Ptr()),
                ctx.ReplaceNodes(TExprNode::TListType{flatMap.Lambda().Body().Ptr()}, replaces))};

            return Build<TCoFlatMap>(ctx, node.Pos())
                .Input(in)
                .Lambda(NewLambdaFrom(ctx, flatMap.Lambda().Pos(), replaces, flatMap.Lambda().Args().Ref(), newLambdaBody.Body()))
                .Done();
        }
    };

    if (!hasResidual) {
        return DoRewriteIndexRead(read, ctx, tableDesc, implTable, extraColumns, filter);
    } else {
        auto newRead = DoRewriteIndexRead(read, ctx, tableDesc, implTable, extraColumns, filter);
        TNodeOnNodeOwnedMap replaces;
        YQL_ENSURE(flatMap.Lambda().Body().Maybe<TCoConditionalValueBase>());
        replaces.emplace(flatMap.Lambda().Body().Raw(), flatMap.Lambda().Body().Cast<TCoConditionalValueBase>().Value().Ptr());

        auto newLambdaBody = TCoLambda{ctx.NewLambda(
            flatMap.Lambda().Pos(),
            std::move(flatMap.Lambda().Args().Ptr()),
            ctx.ReplaceNodes(TExprNode::TListType{flatMap.Lambda().Body().Ptr()}, replaces))};

        return Build<TCoMap>(ctx, node.Pos())
            .Input(newRead)
            .Lambda(NewLambdaFrom(ctx, flatMap.Lambda().Pos(), replaces, flatMap.Lambda().Args().Ref(), newLambdaBody.Body()))
            .Done();
    }
}

TExprBase KqpRewriteTakeOverIndexRead(const TExprBase& node, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx,
                                    const TParentsMap& parentsMap)
{
    if (!node.Maybe<TCoTake>()) {
        return node;
    }

    auto take = node.Maybe<TCoTake>().Cast();

    auto maybeSkip = take.Input().Maybe<TCoSkip>();

    auto maybeFlatMap = maybeSkip ? take.Input().Cast<TCoSkip>().Input().Maybe<TCoFlatMap>() : take.Input().Maybe<TCoFlatMap>();
    TExprBase input = maybeFlatMap ? maybeFlatMap.Cast().Input() : (maybeSkip ? maybeSkip.Cast().Input() : take.Input());

    auto readTableIndex = TReadMatch::MatchIndexedRead(input, kqpCtx);
    if (!readTableIndex)
        return node;

    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, readTableIndex.Table().Path());
    const auto indexName = readTableIndex.Index().Value();
    auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(indexName);
    if (TIndexDescription::IsVectorIndex(indexDesc->Type)) {
        // TODO(mbkkt) some warning?
        return node;
    }
    const auto& implTableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, implTable->Name);

    TVector<TString> extraColumns;
    bool hasResidual = true && maybeFlatMap;
    if (maybeFlatMap && !CanPushFlatMap(maybeFlatMap.Cast(), implTableDesc, parentsMap, extraColumns, hasResidual))
        return node;

    auto filter = [&](const TExprBase& in) mutable {
        auto takeChild = in;

        if (maybeFlatMap)
        {
            auto flatMap = maybeFlatMap.Cast();
            if (!hasResidual) {
                takeChild = Build<TCoFlatMap>(ctx, node.Pos())
                    .Input(in)
                    .Lambda(ctx.DeepCopyLambda(flatMap.Lambda().Ref()))
                    .Done();
            } else {
                TNodeOnNodeOwnedMap replaces;
                YQL_ENSURE(flatMap.Lambda().Body().Maybe<TCoConditionalValueBase>());
                replaces.emplace(flatMap.Lambda().Body().Maybe<TCoConditionalValueBase>().Value().Raw(), flatMap.Lambda().Args().Arg(0).Ptr());

                auto newLambdaBody = TCoLambda{ctx.NewLambda(
                    flatMap.Lambda().Pos(),
                    std::move(flatMap.Lambda().Args().Ptr()),
                    ctx.ReplaceNodes(TExprNode::TListType{flatMap.Lambda().Body().Ptr()}, replaces))};

                takeChild = Build<TCoFlatMap>(ctx, node.Pos())
                    .Input(in)
                    .Lambda(NewLambdaFrom(ctx, flatMap.Lambda().Pos(), replaces, flatMap.Lambda().Args().Ref(), newLambdaBody.Body()))
                    .Done();
            }
        }

        if (maybeSkip) {
            takeChild = TExprBase(ctx.ChangeChild(*maybeSkip.Cast().Ptr(), TCoSkip::idx_Input, takeChild.Ptr()));
        }
        // Change input for TCoTake. New input is result of TKqlReadTable.
        auto result = TExprBase(ctx.ChangeChild(*node.Ptr(), TCoTake::idx_Input, takeChild.Ptr()));
        return result;
    };

    if (!hasResidual) {
        return DoRewriteIndexRead(readTableIndex, ctx, tableDesc, implTable, extraColumns, filter);
    } else {
        auto flatMap = maybeFlatMap.Cast();
        auto newRead = DoRewriteIndexRead(readTableIndex, ctx, tableDesc, implTable, extraColumns, filter);
        TNodeOnNodeOwnedMap replaces;
        YQL_ENSURE(flatMap.Lambda().Body().Maybe<TCoConditionalValueBase>());
        replaces.emplace(flatMap.Lambda().Body().Raw(), flatMap.Lambda().Body().Cast<TCoConditionalValueBase>().Value().Ptr());

        auto newLambdaBody = TCoLambda{ctx.NewLambda(
            flatMap.Lambda().Pos(),
            std::move(flatMap.Lambda().Args().Ptr()),
            ctx.ReplaceNodes(TExprNode::TListType{flatMap.Lambda().Body().Ptr()}, replaces))};

        return Build<TCoMap>(ctx, node.Pos())
            .Input(newRead)
            .Lambda(NewLambdaFrom(ctx, flatMap.Lambda().Pos(), replaces, flatMap.Lambda().Args().Ref(), newLambdaBody.Body()))
            .Done();

    }
}

} // namespace NKikimr::NKqp::NOpt
