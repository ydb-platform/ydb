#include "kqp_opt_log.h"
#include "kqp_opt_log_impl.h"
#include "kqp_opt_log_rules.h"

#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/kqp_user_request_context.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <ydb/library/yql/dq/opt/dq_opt_join.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_join.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NCommon;
using namespace NYql::NDq;
using namespace NYql::NNodes;

namespace {

bool GetEquiJoinKeyTypes(TExprBase leftInput, const TString& leftColumnName, const TKikimrTableDescription& rightTable,
    const TString& rightColumnName, const TTypeAnnotationNode*& leftData, const TTypeAnnotationNode*& rightData)
{
    auto rightType = rightTable.GetColumnType(rightColumnName);
    YQL_ENSURE(rightType);
    if (rightType->GetKind() == ETypeAnnotationKind::Optional) {
        rightType = rightType->Cast<TOptionalExprType>()->GetItemType();
    }

    auto leftInputType = leftInput.Ref().GetTypeAnn();
    YQL_ENSURE(leftInputType);
    YQL_ENSURE(leftInputType->GetKind() == ETypeAnnotationKind::List);
    auto itemType = leftInputType->Cast<TListExprType>()->GetItemType();
    YQL_ENSURE(itemType->GetKind() == ETypeAnnotationKind::Struct);
    auto structType = itemType->Cast<TStructExprType>();
    auto memberIndex = structType->FindItem(leftColumnName);
    YQL_ENSURE(memberIndex, "Column '" << leftColumnName << "' not found in " << *((TTypeAnnotationNode*) structType));

    auto leftType = structType->GetItems()[*memberIndex]->GetItemType();
    if (leftType->GetKind() == ETypeAnnotationKind::Optional) {
        leftType = leftType->Cast<TOptionalExprType>()->GetItemType();
    }

    if (rightType->GetKind() != ETypeAnnotationKind::Data || leftType->GetKind() != ETypeAnnotationKind::Data) {
        Y_ENSURE(rightType->GetKind() == ETypeAnnotationKind::Pg);
        Y_ENSURE(leftType->GetKind() == ETypeAnnotationKind::Pg);
        rightData = rightType->Cast<TPgExprType>();
        leftData = leftType->Cast<TPgExprType>();
        return true;
    }

    rightData = rightType->Cast<TDataExprType>();
    leftData = leftType->Cast<TDataExprType>();
    return true;
}

TExprBase ConvertToTuples(const TSet<TString>& columns, const TCoArgument& structArg, TExprContext& ctx,
    TPositionHandle pos)
{
    TVector<TExprBase> tuples{Reserve(columns.size())};

    for (const auto& key : columns) {
        tuples.emplace_back(Build<TCoMember>(ctx, pos)
            .Struct(structArg)
            .Name().Build(key)
            .Done());
    }

    if (tuples.size() == 1) {
        return tuples[0];
    }

    return Build<TExprList>(ctx, pos)
        .Add(tuples)
        .Done();
}

TExprBase DeduplicateByMembers(const TExprBase& expr,  const TMaybeNode<TCoLambda>& filter, const TSet<TString>& members,
    TExprContext& ctx, TPositionHandle pos)
{
    TMaybeNode<TCoLambda> lambda;
    if (filter.IsValid()) {
        lambda = Build<TCoLambda>(ctx, pos)
            .Args({"tuple"})
            .Body<TCoTake>()
                .Input<TCoFilter>()
                    .Input<TCoNth>()
                        .Tuple("tuple")
                        .Index().Value("1").Build()
                        .Build()
                    .Lambda(filter.Cast())
                    .Build()
                .Count<TCoUint64>()
                    .Literal().Value("1").Build()
                    .Build()
                .Build()
            .Done();
    } else {
        lambda = Build<TCoLambda>(ctx, pos)
            .Args({"tuple"})
            .Body<TCoTake>()
                .Input<TCoNth>()
                    .Tuple("tuple")
                    .Index().Value("1").Build()
                    .Build()
                .Count<TCoUint64>()
                    .Literal().Value("1").Build()
                    .Build()
                .Build()
            .Done();
    }

    auto structArg = Build<TCoArgument>(ctx, pos)
        .Name("struct")
        .Done();

    return Build<TCoPartitionByKey>(ctx, pos)
            .Input(expr)
            .KeySelectorLambda()
                .Args(structArg)
                .Body(ConvertToTuples(members, structArg, ctx, pos))
                .Build()
            .SortDirections<TCoVoid>()
                .Build()
            .SortKeySelectorLambda<TCoVoid>()
                .Build()
            .ListHandlerLambda()
                .Args({"stream"})
                .Body<TCoFlatMap>()
                    .Input("stream")
                    .Lambda(lambda.Cast())
                    .Build()
                .Build()
            .Done();
}

[[maybe_unused]]
bool IsKqlPureExpr(const TExprBase& expr) {
    auto node = FindNode(expr.Ptr(), [](const TExprNode::TPtr& node) {
        return node->IsCallable()
            && (node->Content().StartsWith("Kql")
                || node->Content().StartsWith("Kqp")
                || node->Content().StartsWith("Dq"));
    });
    return node.Get() == nullptr;
}

TDqJoin FlipLeftSemiJoin(const TDqJoin& join, TExprContext& ctx) {
    Y_DEBUG_ABORT_UNLESS(join.JoinType().Value() == "LeftSemi");

    TVector<TCoAtom> leftJoinKeyNames;
    leftJoinKeyNames.reserve(join.JoinKeys().Size());
    TVector<TCoAtom> rightJoinKeyNames;
    rightJoinKeyNames.reserve(join.JoinKeys().Size());

    auto joinKeysBuilder = Build<TDqJoinKeyTupleList>(ctx, join.Pos());
    for (const auto& keys : join.JoinKeys()) {
        joinKeysBuilder.Add<TDqJoinKeyTuple>()
            .LeftLabel(keys.RightLabel())
            .LeftColumn(keys.RightColumn())
            .RightLabel(keys.LeftLabel())
            .RightColumn(keys.LeftColumn())
            .Build();
        leftJoinKeyNames.emplace_back(keys.RightColumn());
        rightJoinKeyNames.emplace_back(keys.LeftColumn());
    }

    return Build<TDqJoin>(ctx, join.Pos())
        .LeftInput(join.RightInput())
        .LeftLabel(join.RightLabel())
        .RightInput(join.LeftInput())
        .RightLabel(join.LeftLabel())
        .JoinType().Build("RightSemi")
        .JoinKeys(joinKeysBuilder.Done())
        .LeftJoinKeyNames()
            .Add(leftJoinKeyNames).Build()
        .RightJoinKeyNames()
            .Add(rightJoinKeyNames).Build()
        .JoinAlgo(join.JoinAlgo())
        .Done();
}

TExprBase BuildLookupIndex(TExprContext& ctx, const TPositionHandle pos,
    const TKqpTable& table, const TCoAtomList& columns,
    const TExprBase& keysToLookup, const TVector<TCoAtom>& skipNullColumns, const TString& indexName)
{
    TKqpStreamLookupSettings settings;
    settings.Strategy = EStreamLookupStrategyType::LookupRows;
    return Build<TKqlStreamLookupIndex>(ctx, pos)
        .Table(table)
        .LookupKeys<TCoSkipNullMembers>()
            .Input(keysToLookup)
            .Members()
                .Add(skipNullColumns)
                .Build()
            .Build()
        .Columns(columns)
        .Index()
            .Build(indexName)
        .Settings(settings.BuildNode(ctx, pos))
        .Done();
}

TExprBase BuildLookupTable(TExprContext& ctx, const TPositionHandle pos,
    const TKqpTable& table, const TCoAtomList& columns,
    const TExprBase& keysToLookup, const TVector<TCoAtom>& skipNullColumns)
{
    TKqpStreamLookupSettings settings;
    settings.Strategy = EStreamLookupStrategyType::LookupRows;
    return Build<TKqlStreamLookupTable>(ctx, pos)
        .Table(table)
        .LookupKeys<TCoSkipNullMembers>()
            .Input(keysToLookup)
            .Members()
                .Add(skipNullColumns)
                .Build()
            .Build()
        .Columns(columns)
        .Settings(settings.BuildNode(ctx, pos))
        .Done();
}

TVector<TExprBase> CreateRenames(const TMaybeNode<TCoFlatMap>& rightFlatmap, const TCoAtomList& tableColumns,
    const TCoArgument& arg, const TStringBuf& rightLabel, TPositionHandle pos, TExprContext& ctx)
{
    TVector<TExprBase> renames;
    if (rightFlatmap) {
        const auto& flatMapType = GetSeqItemType(*rightFlatmap.Ref().GetTypeAnn());
        YQL_ENSURE(flatMapType.GetKind() == ETypeAnnotationKind::Struct);
        renames.reserve(flatMapType.Cast<TStructExprType>()->GetSize());

        for (const auto& column : flatMapType.Cast<TStructExprType>()->GetItems()) {
            renames.emplace_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name<TCoAtom>()
                        .Build(Join('.', rightLabel, column->GetName()))
                    .Value<TCoMember>()
                        .Struct(arg)
                        .Name<TCoAtom>()
                            .Build(column->GetName())
                        .Build()
                    .Done());
        }
    } else {
        renames.reserve(tableColumns.Size());

        for (const auto& column : tableColumns) {
            renames.emplace_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name<TCoAtom>()
                        .Build(Join('.', rightLabel, column.Value()))
                    .Value<TCoMember>()
                        .Struct(arg)
                        .Name(column)
                        .Build()
                    .Done());
        }
    }
    return renames;
}

bool IsParameterToListOfStructsRepack(const TExprBase& expr) {
    // Looking for next patterns:
    //  - (FlatMap $in (lambda '($x) (Just (AsStruct '('"key" $x)))))
    //  - (FlatMap $in (lambda '($x) (Just (AsStruct '('"key" (Nth $x '0)) '('"key2" (Nth $x '1))) ...)))

    if (!expr.Maybe<TCoFlatMap>().Input().Maybe<TCoParameter>()) {
        return false;
    }
    auto lambda = expr.Cast<TCoFlatMap>().Lambda();
    if (lambda.Args().Size() != 1) {
        return false;
    }
    if (!lambda.Body().Maybe<TCoJust>().Input().Maybe<TCoAsStruct>()) {
        return false;
    }
    auto lambdaArg = lambda.Args().Arg(0).Raw();
    auto asStruct = lambda.Body().Cast<TCoJust>().Input().Cast<TCoAsStruct>();

    for (const auto& member : asStruct.Args()) {
        if (member->Child(1) == lambdaArg) {
            continue;
        }
        if (member->Child(1)->IsCallable("Nth") && member->Child(1)->Child(0) == lambdaArg) {
            continue;
        }
        return false;
    }

    return true;
}

// #define DBG(...) YQL_CLOG(DEBUG, ProviderKqp) << __VA_ARGS__
#define DBG(...)

TMaybeNode<TExprBase> BuildKqpStreamIndexLookupJoin(
    const TDqJoin& join,
    TExprBase leftInput,
    const TString& indexName,
    const TPrefixLookup& rightLookup,
    const TKqpMatchReadResult& rightReadMatch,
    const THashMap<TString, TString> rightTableUnmatchedJoinKeys,
    TExprContext& ctx)
{
    TString leftLabel = join.LeftLabel().Maybe<TCoAtom>() ? TString(join.LeftLabel().Cast<TCoAtom>().Value()) : "";
    TString rightLabel = join.RightLabel().Maybe<TCoAtom>() ? TString(join.RightLabel().Cast<TCoAtom>().Value()) : "";

    TMaybeNode<TCoAtomList> lookupColumns;

    if (rightReadMatch.ExtractMembers) {
        lookupColumns = rightReadMatch.ExtractMembers.Cast().Members();
    } else if (auto read = rightReadMatch.Read.Maybe<TKqlReadTableBase>()) {
        lookupColumns = read.Columns().Cast();
    } else {
        auto readRanges = rightReadMatch.Read.Maybe<TKqlReadTableRangesBase>();
        lookupColumns = readRanges.Columns().Cast();
    }

    TMaybeNode<TCoLambda> extraRightFilter = rightLookup.Filter;

    if (extraRightFilter.IsValid()) {
        const TSet<TString>& usedColumns = *rightLookup.FilterUsedColumnsHint;
        if (rightLookup.FilterUsedColumnsHint) {
            TSet<TString> lookupColumnsSet;
            for (auto&& column : lookupColumns.Cast()) {
                lookupColumnsSet.insert(column.StringValue());
            }
            bool rebuildColumns = false;
            for (auto& column : usedColumns) {
                if (!lookupColumnsSet.contains(column)) {
                    lookupColumnsSet.insert(column);
                    rebuildColumns = true;
                }
            }
            // we should expand list of read columns
            // narrow it immediately after filter
            if (rebuildColumns) {
                TVector<TCoAtom> newColumns;
                auto pos = extraRightFilter.Cast().Pos();
                for (auto& column : lookupColumnsSet) {
                    newColumns.push_back(Build<TCoAtom>(ctx, pos).Value(column).Done());
                }
                auto arg = Build<TCoArgument>(ctx, pos).Name("_extract_members_arg").Done();
                extraRightFilter = Build<TCoLambda>(ctx, pos)
                    .Args({arg})
                    .Body<TCoExtractMembers>()
                        .Members(lookupColumns.Cast())
                        .Input<TCoFlatMap>()
                            .Lambda(ctx.DeepCopyLambda(extraRightFilter.Cast().Ref()))
                            .Input<TCoJust>().Input(arg).Build()
                            .Build()
                        .Build()
                    .Done();
                lookupColumns = Build<TCoAtomList>(ctx, pos)
                    .Add(newColumns)
                    .Done();
            }
        } else {
            return {};
        }
    }

    TKqpStreamLookupSettings settings;
    settings.AllowNullKeysPrefixSize = rightLookup.PrefixSize;
    settings.Strategy = join.JoinType().Value() == "LeftSemi"
        ? EStreamLookupStrategyType::LookupSemiJoinRows
        : EStreamLookupStrategyType::LookupJoinRows;

    TMaybeNode<TExprBase> lookupJoin;
    if (indexName) {
        lookupJoin = Build<TKqlStreamLookupIndex>(ctx, join.Pos())
            .Table(rightLookup.MainTable)
            .LookupKeys(leftInput)
            .Columns(lookupColumns.Cast())
            .Index().Build(indexName)
            .Settings(settings.BuildNode(ctx, join.Pos()))
            .Done();
    } else {
        lookupJoin = Build<TKqlStreamLookupTable>(ctx, join.Pos())
            .Table(rightLookup.MainTable)
            .LookupKeys(leftInput)
            .Columns(lookupColumns.Cast())
            .Settings(settings.BuildNode(ctx, join.Pos()))
            .Done();
    }

    // Stream lookup join output: stream<tuple<left_row_struct, optional<right_row_struct>, ui64>>
    // so we should apply filters to second element of tuple for each row
    auto arg = Build<TCoArgument>(ctx, join.Pos()).Name("_join_tuple_argument").Done();
    TExprBase maybeLeftRow = Build<TCoNth>(ctx, join.Pos())
        .Tuple(arg)
        .Index().Value("0").Build()
        .Done();

    TExprBase maybeRightRow = Build<TCoNth>(ctx, join.Pos())
        .Tuple(arg)
        .Index().Value("1").Build()
        .Done();

    TExprBase newSecondElement = maybeRightRow;

    if (!rightTableUnmatchedJoinKeys.empty()) {
        TVector<TExprBase> onConditions;

        for(auto [rightJoinKey, leftJoinKey] : rightTableUnmatchedJoinKeys) {
            onConditions.push_back(
                Build<TCoCmpEqual>(ctx, join.Pos())
                    .Left<TCoMember>()
                        .Struct(maybeLeftRow)
                        .Name<TCoAtom>().Build(leftJoinKey)
                        .Build()
                    .Right<TCoMember>()
                        .Struct(maybeRightRow)
                        .Name<TCoAtom>().Build(rightJoinKey)
                        .Build()
                    .Done()
            );
        }

        newSecondElement = Build<TCoOptionalIf>(ctx, join.Pos())
            .Predicate<TCoCoalesce>()
                .Predicate<TCoAnd>()
                    .Add(onConditions)
                    .Build()
                .Value<TCoBool>()
                    .Literal().Build("false")
                    .Build()
                .Build()
            .Value<TCoUnwrap>()
                .Optional(newSecondElement)
                .Build()
            .Done();
    }

    if (extraRightFilter.IsValid()) {
        newSecondElement = Build<TCoFlatMap>(ctx, join.Pos())
            .Input(newSecondElement)
            .Lambda(ctx.DeepCopyLambda(extraRightFilter.Cast().Ref()))
            .Done();
    }

    newSecondElement = rightReadMatch.BuildProcessNodes(newSecondElement, ctx);

    if (newSecondElement.Raw() != maybeRightRow.Raw()) {
        lookupJoin = Build<TCoMap>(ctx, join.Pos())
            .Input(lookupJoin.Cast())
            .Lambda()
                .Args({arg})
                .Body<TExprList>()
                    .Add<TCoNth>()
                        .Tuple(arg)
                        .Index().Value("0").Build()
                        .Build()
                    .Add(newSecondElement)
                    .Add<TCoNth>()
                        .Tuple(arg)
                        .Index().Value("2").Build()
                        .Build()
                    .Build()
                .Build()
            .Done();
    }

    auto builtJoin = Build<TKqlIndexLookupJoin>(ctx, join.Pos())
        .Input(lookupJoin.Cast())
        .LeftLabel().Build(leftLabel)
        .RightLabel().Build(rightLabel)
        .JoinType(join.JoinType())
        .Done();

    return builtJoin;
}

bool IsEmptyRanges(const TKqlReadTableRanges& readTableRanges) {
    return !!readTableRanges.Ranges().Maybe<TCoVoid>();
}

TMaybeNode<TExprBase> KqpJoinToIndexLookupImpl(const TDqJoin& join, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx) {
    if (!join.RightLabel().Maybe<TCoAtom>()) {
        // Lookup only in tables
        return {};
    }

    static THashSet<TStringBuf> supportedJoinKinds = {"Inner", "Left", "LeftOnly", "LeftSemi", "RightSemi"};
    if (!supportedJoinKinds.contains(join.JoinType().Value())) {
        return {};
    }

    TString lookupTable;
    TString indexName;

    auto rightReadMatch = MatchRead(join.RightInput(), [](TExprBase node) {
            return node.Maybe<TKqlReadTableBase>() || node.Maybe<TKqlReadTableRangesBase>();
        });

    if (!rightReadMatch || rightReadMatch->FlatMap && !IsPassthroughFlatMap(rightReadMatch->FlatMap.Cast(), nullptr)) {
        return {};
    }

    TMaybeNode<TCoAtomList> rightColumns;
    TMaybeNode<TCoAtomList> lookupColumns;
    size_t rightPrefixSize;
    TMaybeNode<TExprBase> rightPrefixExpr;

    auto rightRead = rightReadMatch->Read;
    if (kqpCtx.Config->IsAutoIndexSelectionForIndexLookupJoinEnabled()) {
        // We cannot change the right side, if predicate was pushed.
        if (auto maybeReadTableRanges = rightRead.Maybe<TKqlReadTableRanges>(); maybeReadTableRanges && IsEmptyRanges(maybeReadTableRanges.Cast())) {
            const auto readTableRanges = maybeReadTableRanges.Cast();
            const auto& mainTableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, readTableRanges.Table().Path());
            if (mainTableDesc.Metadata->Kind != NYql::EKikimrTableKind::Olap) {
                THashSet<TString> rightJoinKeys;
                for (ui32 i = 0; i < join.JoinKeys().Size(); ++i) {
                    TString key = TString(join.JoinKeys().Item(i).RightColumn().Value());
                    rightJoinKeys.insert(key);
                }
                if (auto idx = ChooseIndexForLookupJoin(mainTableDesc, rightJoinKeys)) {
                    rightRead = RedirectReadToIndex(rightRead, *idx, ctx);
                }
            }
        }
    }

    auto prefixLookup = RewriteReadToPrefixLookup(rightRead, ctx, kqpCtx, kqpCtx.Config->GetIdxLookupJoinPointsLimit());
    if (prefixLookup) {
        lookupTable = prefixLookup->LookupTableName;
        indexName = prefixLookup->IndexName;
        lookupColumns = prefixLookup->LookupColumns;
        rightColumns = prefixLookup->ResultColumns;

        rightPrefixSize = prefixLookup->PrefixSize;
        rightPrefixExpr = prefixLookup->PrefixExpr;
    } else {
        return {};
    }

    const auto& rightTableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, lookupTable);
    if (rightTableDesc.Metadata->Kind == NYql::EKikimrTableKind::Olap) {
        return {};
    }

    TMap<std::string_view, TString> rightJoinKeyToLeft;
    THashMap<TString, TString> rightTableUnmatchedJoinKeys;
    TVector<TCoAtom> rightKeyColumns;
    rightKeyColumns.reserve(join.JoinKeys().Size());
    TSet<TString> leftJoinKeys;
    std::map<std::string_view, std::set<TString>> equalLeftKeys;

    for (ui32 i = 0; i < join.JoinKeys().Size(); ++i) {
        const auto& keyTuple = join.JoinKeys().Item(i);

        auto leftKey = (join.LeftLabel().Maybe<TCoVoid>() || join.LeftLabel().Maybe<TCoAtomList>())
            ? Join('.', keyTuple.LeftLabel().Value(), keyTuple.LeftColumn().Value())
            : keyTuple.LeftColumn().StringValue();

        rightKeyColumns.emplace_back(keyTuple.RightColumn()); // unique elements
        rightTableUnmatchedJoinKeys.emplace(TString(keyTuple.RightColumn().Value()), TString(leftKey));

        auto [iter, newValue] = rightJoinKeyToLeft.emplace(keyTuple.RightColumn().Value(), leftKey);
        if (!newValue) {
            equalLeftKeys[iter->second].emplace(leftKey);
        }

        leftJoinKeys.emplace(leftKey);
    }

    const bool useStreamIndexLookupJoin = (kqpCtx.IsDataQuery() || kqpCtx.IsGenericQuery())
        && kqpCtx.Config->GetEnableKqpDataQueryStreamIdxLookupJoin();

    auto leftRowArg = Build<TCoArgument>(ctx, join.Pos())
        .Name("leftRowArg")
        .Done();

    auto prefixRowArg = Build<TCoArgument>(ctx, join.Pos())
        .Name("prefixArg")
        .Done();

    TVector<TExprBase> lookupMembers;
    TVector<TCoAtom> skipNullColumns;
    ui32 fixedPrefix = 0;
    TSet<TString> deduplicateLeftColumns;
    TVector<TExprBase> prefixFilters;

    TVector<const TItemExprType*> nullLookupMembersItems;

    for (auto& rightColumnName : rightTableDesc.Metadata->KeyColumnNames) {
        TExprNode::TPtr member;

        auto leftColumn = rightJoinKeyToLeft.FindPtr(rightColumnName);

        if (fixedPrefix < rightPrefixSize) {
            if (leftColumn) {
                prefixFilters.push_back(
                    Build<TCoCmpEqual>(ctx, join.Pos())
                        .Left<TCoNth>()
                            .Tuple(prefixRowArg)
                            .Index().Value(ToString(fixedPrefix)).Build()
                            .Build()
                        .Right<TCoMember>()
                            .Struct(leftRowArg)
                            .Name().Build(*leftColumn)
                            .Build()
                        .Done());
                deduplicateLeftColumns.insert(*leftColumn);
            }

            member = Build<TCoNth>(ctx, prefixRowArg.Pos())
                .Tuple(prefixRowArg)
                .Index().Value(ToString(fixedPrefix)).Build()
                .Done().Ptr();
            fixedPrefix++;
        } else {
            if (!leftColumn) {
                break;
            }
            deduplicateLeftColumns.insert(*leftColumn);

            member = Build<TCoMember>(ctx, join.Pos())
                .Struct(leftRowArg)
                .Name().Build(*leftColumn)
                .Done().Ptr();

            const TTypeAnnotationNode* leftType;
            const TTypeAnnotationNode* rightType;
            if (!GetEquiJoinKeyTypes(join.LeftInput(), *leftColumn, rightTableDesc, rightColumnName, leftType, rightType)) {
                return {};
            }

            if (leftType->GetKind() == ETypeAnnotationKind::Pg) {
                Y_ENSURE(rightType->GetKind() == ETypeAnnotationKind::Pg);
                auto* leftPgType = static_cast<const TPgExprType*>(leftType);
                auto* rightPgType = static_cast<const TPgExprType*>(rightType);
                if (leftPgType != rightPgType) {
                    // TODO: Emit PgCast
                    return {};
                }
            } else {
                Y_ENSURE(leftType->GetKind() == ETypeAnnotationKind::Data);
                Y_ENSURE(rightType->GetKind() == ETypeAnnotationKind::Data);
                auto* leftDataType = static_cast<const TDataExprType*>(leftType);
                auto* rightDataType = static_cast<const TDataExprType*>(rightType);
                if (leftDataType != rightDataType) {
                    bool canCast = IsDataTypeNumeric(leftDataType->GetSlot()) && IsDataTypeNumeric(rightDataType->GetSlot());
                    if (!canCast) {
                        canCast = leftDataType->GetName() == "Utf8" && rightDataType->GetName() == "String";
                    }
                    if (canCast) {
                        DBG("------ cast " << leftDataType->GetName() << " to " << rightDataType->GetName());

                        if (useStreamIndexLookupJoin) {
                            // For stream lookup join we should cast keys before join
                            member = Build<TCoSafeCast>(ctx, join.Pos())
                                .Value(member)
                                .Type(ExpandType(join.Pos(), *rightType, ctx))
                                .Done().Ptr();
                        } else {
                            member = Build<TCoConvert>(ctx, join.Pos())
                                .Input(member)
                                .Type().Build(rightDataType->GetName())
                                .Done().Ptr();
                        }
                    } else {
                        DBG("------ can not cast " << leftDataType->GetName() << " to " << rightDataType->GetName());
                        return {};
                    }
                }
            }
        }

        rightTableUnmatchedJoinKeys.erase(rightColumnName);

        lookupMembers.emplace_back(
            Build<TExprList>(ctx, join.Pos())
                .Add<TCoAtom>().Build(rightColumnName)
                .Add(member)
                .Done());

        auto rightType = rightTableDesc.GetColumnType(rightColumnName);
        YQL_ENSURE(rightType);
        if (rightType->GetKind() == ETypeAnnotationKind::Data) {
            rightType = ctx.MakeType<TOptionalExprType>(rightType);
        }

        nullLookupMembersItems.emplace_back(
            ctx.MakeType<TItemExprType>(rightColumnName, rightType));

        if (leftColumn) {
            skipNullColumns.emplace_back(ctx.NewAtom(join.Pos(), rightColumnName));
        }
    }

    const TTypeAnnotationNode* nullLookupMembers = ctx.MakeType<TOptionalExprType>(ctx.MakeType<TStructExprType>(nullLookupMembersItems));

    if (lookupMembers.size() <= fixedPrefix) {
        return {};
    }

    // A residual RightSemi also reuses the left input for lookup keys and the join.
    const bool rightSemiWithResidual = join.JoinType().Value() == "RightSemi" && !rightTableUnmatchedJoinKeys.empty();
    bool needPrecomputeLeft = (kqpCtx.IsDataQuery() || kqpCtx.IsGenericQuery())
        && !join.LeftInput().Maybe<TCoParameter>()
        && !IsParameterToListOfStructsRepack(join.LeftInput())
        && (!useStreamIndexLookupJoin || rightSemiWithResidual);

    TExprBase leftData = needPrecomputeLeft
        ? Build<TDqPrecompute>(ctx, join.Pos())
            .Input(join.LeftInput())
            .Done()
        : join.LeftInput();

    TMaybeNode<TCoLambda> filter;
    TVector<TExprBase> equalLeftKeysConditions;
    auto row = Build<TCoArgument>(ctx, join.Pos())
        .Name("row")
        .Done();

    if (!equalLeftKeys.empty()) {
        for (auto [first, others]: equalLeftKeys) {
            auto v = Build<TCoMember>(ctx, join.Pos())
                .Struct(row)
                .Name().Build(first)
                .Done();

            for (std::string_view other: others) {
                equalLeftKeysConditions.emplace_back(
                    Build<TCoCmpEqual>(ctx, join.Pos())
                        .Left(v)
                        .Right<TCoMember>()
                            .Struct(row)
                            .Name().Build(other)
                            .Build()
                        .Done());
            }
        }

        filter = Build<TCoLambda>(ctx, join.Pos())
            .Args({row})
            .Body<TCoCoalesce>()
                .Predicate<TCoAnd>()
                    .Add(equalLeftKeysConditions)
                    .Build()
                .Value<TCoBool>()
                    .Literal().Build("false")
                    .Build()
                .Build()
            .Done();
    }

    auto wrapWithPrefixFilters = [&](TExprBase body) -> TExprBase {
        if (prefixFilters.empty()) {
            return Build<TCoJust>(ctx, body.Pos())
                .Input(body)
                .Done();
        } else {
            return Build<TCoOptionalIf>(ctx, body.Pos())
            .Predicate<TCoCoalesce>()
                .Predicate<TCoAnd>()
                    .Add(prefixFilters)
                    .Build()
                .Value<TCoBool>()
                    .Literal().Build("false")
                    .Build()
                .Build()
            .Value(body)
            .Done();
        }
    };

    // RightSemi strategy can be executed without join
    if (useStreamIndexLookupJoin && join.JoinType().Value() != "RightSemi") {
        TMaybeNode<TExprBase> joinKeyPredicate;

        TVector<TExprBase> preJoinConditions = prefixFilters;
        if (!equalLeftKeysConditions.empty() || !preJoinConditions.empty()) {
            for (auto& cond : equalLeftKeysConditions) {
                cond = TExprBase(ctx.ReplaceNode(std::move(cond.Ptr()), row.Ref(), leftRowArg.Ptr()));
                preJoinConditions.push_back(cond);
            }

            joinKeyPredicate = Build<TCoCoalesce>(ctx, join.Pos())
                .Predicate<TCoAnd>()
                    .Add(preJoinConditions)
                    .Build()
                .Value<TCoBool>()
                    .Literal().Build("false")
                    .Build()
                .Done();
        } else {
            joinKeyPredicate = Build<TCoBool>(ctx, join.Pos())
                .Literal().Build("true")
                .Done();
        }

        YQL_ENSURE(joinKeyPredicate.IsValid());

        auto leftRowTuple = Build<TExprList>(ctx, join.Pos())
            .Add(leftRowArg)
            .Add<TCoOptionalIf>()
                .Predicate(joinKeyPredicate.Cast())
                .Value<TCoAsStruct>()
                    .Add(lookupMembers)
                    .Build()
                .Build()
            .Done();

        TMaybeNode<TExprBase> leftInput;
        if (fixedPrefix > 0) {
            /*
            When `fixedPrefix > 0`, it indicates a point predicate on the right table (e.g., `SELECT ... FROM b WHERE PK = $param`).

            However, the predicate extraction logic cannot guarantee that the `rightPrefixExpr` will produce a
            non-empty list of point or range conditions. It might happen if the predicate cointains NULLs (e.g. PK = NULL is always false)

            This guarantee is critical for a LEFT JOIN. The join's correctness depends on knowing
            if there is at least one matching row on the right side to determine if the result should be extended or filled with NULLs.
            Therefore, we must explicitly check if the generated list from `rightPrefixExpr` is empty or not.
            */
            leftInput = Build<TCoFlatMap>(ctx, join.Pos())
                .Input(leftData)
                .Lambda()
                    .Args({leftRowArg})
                    .Body<TCoIf>()
                        .Predicate<TCoCmpEqual>()
                            .Left<TCoLength>().List(rightPrefixExpr.Cast()).Build()
                            .Right<TCoUint64>().Literal().Value("0").Build().Build()
                            .Build()
                        .ThenValue<TCoAsList>()
                            .Add<TExprList>()
                                .Add(leftRowArg)
                                .Add<TCoNothing>()
                                    .OptionalType(NCommon::BuildTypeExpr(join.Pos(), *nullLookupMembers, ctx))
                                    .Build()
                                .Build()
                            .Build()
                        .ElseValue<TCoMap>()
                            .Input(rightPrefixExpr.Cast())
                            .Lambda()
                                .Args({prefixRowArg})
                                .Body(leftRowTuple)
                                .Build()
                            .Build()
                        .Build()
                    .Build()
                .Done();
        } else {
            leftInput = Build<TCoFlatMap>(ctx, join.Pos())
                .Input(leftData)
                .Lambda()
                    .Args({leftRowArg})
                    .Body<TCoMap>()
                        .Input(rightPrefixExpr.Cast())
                        .Lambda()
                            .Args({prefixRowArg})
                            .Body(leftRowTuple)
                            .Build()
                        .Build()
                    .Build()
                .Done();
        }

        return BuildKqpStreamIndexLookupJoin(join, leftInput.Cast(), indexName, *prefixLookup, *rightReadMatch, rightTableUnmatchedJoinKeys, ctx);
    }

    auto leftDataDeduplicated = DeduplicateByMembers(leftData, filter, deduplicateLeftColumns, ctx, join.Pos());
    auto keysToLookup = Build<TCoFlatMap>(ctx, join.Pos())
        .Input(leftDataDeduplicated)
        .Lambda()
            .Args({leftRowArg})
            .Body<TCoFlatMap>()
                .Input(rightPrefixExpr.Cast())
                .Lambda()
                    .Args({prefixRowArg})
                    .Body(wrapWithPrefixFilters(Build<TCoAsStruct>(ctx, join.Pos()).Add(lookupMembers).Done()))
                .Build()
            .Build()
        .Build()
        .Done();

    TExprBase lookup = indexName
        ? BuildLookupIndex(ctx, join.Pos(), prefixLookup->MainTable, lookupColumns.Cast(), keysToLookup, skipNullColumns, indexName)
        : BuildLookupTable(ctx, join.Pos(), prefixLookup->MainTable, lookupColumns.Cast(), keysToLookup, skipNullColumns);

    if (prefixLookup->Filter.IsValid()) {
        lookup = Build<TCoFlatMap>(ctx, join.Pos())
            .Input(lookup)
            .Lambda(ctx.DeepCopyLambda(prefixLookup->Filter.Cast().Ref()))
            .Done();
    }

    if (prefixLookup->LookupColumns.Raw() != prefixLookup->ResultColumns.Raw()) {
        lookup = Build<TCoExtractMembers>(ctx, join.Pos())
            .Input(lookup)
            .Members(prefixLookup->ResultColumns)
            .Done();
    }

    // Skip null keys in lookup part as for equijoin semantics null != null,
    // so we can't have nulls in lookup part
    lookup = Build<TCoSkipNullMembers>(ctx, join.Pos())
        .Input(lookup)
        .Members()
            .Add(rightKeyColumns)
            .Build()
        .Done();

    if (rightReadMatch->ExtractMembers) {
        rightColumns = rightReadMatch->ExtractMembers.Cast().Members();
    }

    lookup = rightReadMatch->BuildProcessNodes(lookup, ctx);

    // A lookup alone implements RightSemi only when it enforces every equality.
    // Otherwise retain the join with the original left rows to check residual keys.
    if (join.JoinType().Value() == "RightSemi" && rightTableUnmatchedJoinKeys.empty()) {
        auto arg = TCoArgument(ctx.NewArgument(join.Pos(), "row"));
        auto rightLabel = join.RightLabel().Cast<TCoAtom>().Value();

        TVector<TExprBase> renames = CreateRenames(rightReadMatch->FlatMap, rightColumns.Cast(), arg, rightLabel,
            join.Pos(), ctx);

        lookup = Build<TCoMap>(ctx, join.Pos())
            .Input(lookup)
            .Lambda()
                .Args({arg})
                .Body<TCoAsStruct>()
                    .Add(renames)
                    .Build()
                .Build()
            .Done();

        return lookup;
    }

    return Build<TDqJoin>(ctx, join.Pos())
        .LeftInput(leftData)
        .LeftLabel(join.LeftLabel())
        .RightInput(lookup)
        .RightLabel(join.RightLabel())
        .JoinType(join.JoinType())
        .JoinKeys(join.JoinKeys())
        .LeftJoinKeyNames(join.LeftJoinKeyNames())
        .RightJoinKeyNames(join.RightJoinKeyNames())
        .JoinAlgo(join.JoinAlgo())
        .Done();
}

} // anonymous namespace

TVector<TString> CollectLabels(const TExprBase& node) {
    TVector<TString> rels;

    if (node.Maybe<TDqPrecompute>()) {
        auto precompute = node.Cast<TDqPrecompute>();
        return CollectLabels(precompute.Input());
    }

    if (node.Maybe<TCoExtractMembers>()) {
        return CollectLabels(node.Cast<TCoExtractMembers>().Input());
    }

    if (node.Maybe<TDqJoin>()) {
        auto join = node.Cast<TDqJoin>();

        if (join.LeftLabel().Maybe<TCoAtom>()) {
            rels.push_back(join.LeftLabel().Cast<TCoAtom>().StringValue());
        } else {
            auto lhs = CollectLabels(join.LeftInput());
            rels.insert(rels.end(), std::make_move_iterator(lhs.begin()), std::make_move_iterator(lhs.end()));
        }

        if (join.RightLabel().Maybe<TCoAtom>()) {
            rels.push_back(join.RightLabel().Cast<TCoAtom>().StringValue());
        } else {
            auto rhs = CollectLabels(join.RightInput());
            rels.insert(rels.end(), std::make_move_iterator(rhs.begin()), std::make_move_iterator(rhs.end()));
        }

        return rels;
    }

    return {};
}

TExprBase KqpJoinToIndexLookup(const TExprBase& node, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx, bool useCBO, const TOptimizerHints& hints)
{
    if (!node.Maybe<TDqJoin>()) {
        return node;
    }

    auto join = node.Cast<TDqJoin>();
    if (DqJoinHasAny(join)) {
        // An index lookup does not implement the per-key ANY selection.
        return node;
    }
    auto algo = FromString<EJoinAlgoType>(join.JoinAlgo().StringValue());

    if (algo == EJoinAlgoType::Undefined) {
        useCBO = false;
    }

    if (!useCBO && kqpCtx.IsScanQuery() && !kqpCtx.Config->GetEnableKqpScanQueryStreamIdxLookupJoin()) {
        return node;
    }

    if (useCBO && algo != EJoinAlgoType::LookupJoin && algo != EJoinAlgoType::LookupJoinReverse){
        return node;
    }

    if (join.Ref().GetConstraint<TStreamingConstraintNode>()) {
        return node;
    }

    /*
     * this cycle looks for applied hints for these join labels. if we've found one then we will leave the function.
     * But if it is a LookupJoin we will rewrite it with KqpJoinToIndexLookupImpl because lookup join needs to be rewritten
     */
    auto joinLabels = CollectLabels(node);
    for (const auto& hint: hints.JoinAlgoHints->Hints) {
        if (
            std::unordered_set<TString>(hint.JoinLabels.begin(), hint.JoinLabels.end()) ==
            std::unordered_set<TString>(joinLabels.begin(), joinLabels.end()) && hint.Applied
        ) {
            if (hint.Algo == EJoinAlgoType::LookupJoin || hint.Algo == EJoinAlgoType::LookupJoinReverse) {
                break;
            }

            return node;
        }
    }

    DBG("-- Join: " << KqpExprToPrettyString(join, ctx));

    // SqlIn support (preferred lookup direction)
    if (join.JoinType().Value() == "LeftSemi") {
        auto flipJoin = FlipLeftSemiJoin(join, ctx);
        if (auto indexLookupJoin = KqpJoinToIndexLookupImpl(flipJoin, ctx, kqpCtx)) {
            return indexLookupJoin.Cast();
        }
    }

    if (auto indexLookupJoin = KqpJoinToIndexLookupImpl(join, ctx, kqpCtx)) {
        return indexLookupJoin.Cast();
    }

    return node;
}

namespace {

// Use the comparison type DqBuildHashJoin would choose for two shuffled inputs.
const TTypeAnnotationNode* JoinKeyCastType(const TCoEquiJoinTuple& tuple, const TTypeAnnotationNode* left,
    const TTypeAnnotationNode* right, bool hashOptionality, TExprContext& ctx, const TTypeAnnotationContext& types)
{
    const auto kind = tuple.Type().Value();
    const bool outer = kind != "Inner" && !kind.EndsWith("Semi");
    const TTypeAnnotationNode* common;
    if (kind.StartsWith("Left")) {
        common = JoinDryKeyType(outer, left, right, ctx);
    } else if (kind.StartsWith("Right")) {
        common = JoinDryKeyType(outer, right, left, ctx);
    } else {
        common = JoinCommonDryKeyType(tuple.Pos(), outer, left, right, ctx, types);
    }

    // Block HashV1 includes the presence marker. Match a fallible StrictCast on both sides.
    if (hashOptionality && common && !common->IsOptionalOrNull() && common->GetKind() != ETypeAnnotationKind::Pg &&
        ((CastResult<true>(left, common) | CastResult<true>(right, common)) & NUdf::ECastOptions::MayFail)) {
        return ctx.MakeType<TOptionalExprType>(common);
    }
    return common;
}

// Materialize each conversion once on the input. The original columns remain
// available to other predicates and to the SELECT list.
TExprNode::TPtr CastJoinKeys(const TCoEquiJoin& join, const TKqpOptimizeContext& kqpCtx,
    TExprContext& ctx, const TTypeAnnotationContext& types, bool hashOptionality)
{
    struct TInput {
        const TStructExprType* Type = nullptr;
        TExprNode::TPtr Row;
        TExprNode::TPtr Body;
        THashMap<std::pair<TStringBuf, const TTypeAnnotationNode*>, TExprNode::TPtr> Casts;
    };

    const auto count = join.ArgCount() - 2;
    THashMap<TStringBuf, TInput> inputs;
    for (size_t i = 0; i < count; ++i) {
        const auto input = join.Arg(i).Cast<TCoEquiJoinInput>();
        if (!input.Scope().Maybe<TCoAtom>()) {
            return join.Ptr(); // Legacy CBO requires a single label per input.
        }
        inputs[input.Scope().Ref().Content()].Type = GetSeqItemType(*input.List().Ref().GetTypeAnn()).Cast<TStructExprType>();
    }

    const auto sameKeyType = [hashOptionality](const TTypeAnnotationNode* left, const TTypeAnnotationNode* right) {
        return hashOptionality ? IsSameAnnotation(*left, *right)
                               : IsSameAnnotation(RemoveOptionality(*left), RemoveOptionality(*right));
    };

    auto options = join.Ref().Tail().ChildrenList();
    const auto* outputType = GetSeqItemType(*join.Ref().GetTypeAnn()).Cast<TStructExprType>();
    ui32 nextKey = 0;
    auto castKey = [&](TExprNode::TListType& keys, size_t i, const TTypeAnnotationNode* target) {
        const auto label = keys[i]->Content();
        auto& input = inputs.at(label);
        auto& key = keys[i + 1];
        const auto* src = input.Type->FindItemType(key->Content());
        if (sameKeyType(src, target)) {
            return;
        }

        auto& name = input.Casts[std::pair{key->Content(), target}];
        if (!name) {
            const auto pos = key->Pos();
            if (!input.Row) {
                input.Body = input.Row = ctx.NewArgument(pos, "row");
            }
            // An EquiJoin rename can expose an alias that is absent from the input schema.
            do {
                name = ctx.NewAtom(pos, TStringBuilder() << "_kqp_join_key_" << nextKey++);
            } while (input.Type->FindItemType(name->Content()) ||
                     outputType->FindItemType(FullColumnName(label, name->Content())) ||
                     outputType->FindItemType(name->Content()));

            auto member = ctx.NewCallable(pos, "Member", {input.Row, key});
            auto cast = ctx.NewCallable(pos, "StrictCast", {member, ExpandType(pos, *target, ctx)});
            input.Body = ctx.NewCallable(pos, "AddMember", {input.Body, name, cast});
            options.push_back(ctx.NewList(pos, {ctx.NewAtom(pos, "rename"),
                ctx.NewAtom(pos, FullColumnName(label, name->Content())), ctx.NewAtom(pos, "")}));
        }
        key = name;
    };

    auto rewrite = [&](auto&& self, const TExprNode::TPtr& scope) -> TExprNode::TPtr {
        if (scope->IsAtom()) {
            return scope;
        }
        const TCoEquiJoinTuple tuple(scope);
        const auto leftKeys = tuple.LeftKeys();
        const auto rightKeys = tuple.RightKeys();
        TExprNode::TListType lhs, rhs;
        for (size_t i = 0; i < leftKeys.Size(); i += 2) {
            const auto* left = inputs.at(leftKeys.Item(i).Value()).Type->FindItemType(leftKeys.Item(i + 1).Value());
            const auto* right = inputs.at(rightKeys.Item(i).Value()).Type->FindItemType(rightKeys.Item(i + 1).Value());
            if (sameKeyType(left, right)) {
                continue;
            }
            const auto* common = JoinKeyCastType(tuple, left, right, hashOptionality, ctx, types);
            if (!common) {
                continue;
            }
            if (lhs.empty()) {
                lhs = leftKeys.Ref().ChildrenList();
                rhs = rightKeys.Ref().ChildrenList();
            }
            castKey(lhs, i, common);
            castKey(rhs, i, common);
        }

        auto left = self(self, tuple.LeftScope().Ptr());
        auto right = self(self, tuple.RightScope().Ptr());
        if (lhs.empty() && left == tuple.LeftScope().Ptr() && right == tuple.RightScope().Ptr()) {
            return scope;
        }
        return ctx.NewList(tuple.Pos(), {tuple.Type().Ptr(), left, right,
            lhs.empty() ? leftKeys.Ptr() : ctx.NewList(leftKeys.Pos(), std::move(lhs)),
            rhs.empty() ? rightKeys.Ptr() : ctx.NewList(rightKeys.Pos(), std::move(rhs)), tuple.Options().Ptr()});
    };

    auto tree = rewrite(rewrite, join.Arg(count).Ptr());
    if (tree == join.Arg(count).Ptr()) {
        return join.Ptr();
    }
    // Row-store joins cannot eliminate shuffles and may use index lookups.
    if (FindNode(join.Ptr(), [&](const TExprNode::TPtr& node) {
        auto table = TMaybeNode<TKqpTable>(node);
        return table && (table.Cast().PathId() == "" ||
            kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, table.Cast().Path()).Metadata->Kind == EKikimrTableKind::Datashard);
    })) {
        return join.Ptr();
    }

    auto args = join.Ref().ChildrenList();
    for (size_t i = 0; i < count; ++i) {
        auto& input = inputs.at(args[i]->Tail().Content());
        if (input.Row) {
            auto lambda = ctx.NewLambda(join.Pos(), ctx.NewArguments(join.Pos(), {input.Row}), std::move(input.Body));
            auto map = ctx.NewCallable(join.Pos(), "Map", {args[i]->ChildPtr(0), lambda});
            args[i] = ctx.ChangeChild(*args[i], TCoEquiJoinInput::idx_List, std::move(map));
        }
    }
    args[count] = std::move(tree);
    args.back() = ctx.NewList(join.Ref().Tail().Pos(), std::move(options));
    return ctx.ChangeChildren(join.Ref(), std::move(args));
}

} // namespace

TAutoPtr<IGraphTransformer> CreateKqpJoinKeyCastsTransformer(const TIntrusivePtr<TKqpOptimizeContext>& kqpCtx,
    TTypeAnnotationContext& types)
{
    return CreateFunctorTransformer([kqpCtx, &types](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        const auto& config = kqpCtx->Config;
        if (!config->OptShuffleElimination.Get().GetOrElse(config->GetDefaultEnableShuffleElimination()) ||
            config->CostBasedOptimizationLevel.Get().GetOrElse(config->GetDefaultCostBasedOptimizationLevel()) <= 1) {
            output = input;
            return IGraphTransformer::TStatus(IGraphTransformer::TStatus::Ok);
        }

        const auto hash = config->HashShuffleFuncType.Get().GetOrElse(config->GetDqDefaultHashShuffleFuncType());
        const auto shardHash = config->ColumnShardHashShuffleFuncType.Get().GetOrElse(EHashShuffleFuncType::ColumnShardHashV1);
        const bool hashOptionality = hash == EHashShuffleFuncType::HashV1 || shardHash == EHashShuffleFuncType::HashV1;
        return OptimizeExpr(input, output, [&](const TExprNode::TPtr& node, TExprContext& ctx) {
            if (auto join = TMaybeNode<TCoEquiJoin>(node)) {
                return CastJoinKeys(join.Cast(), *kqpCtx, ctx, types, hashOptionality);
            }
            return node;
        }, ctx, TOptimizeExprSettings(nullptr));
    });
}

#undef DBG

} // namespace NKikimr::NKqp::NOpt
