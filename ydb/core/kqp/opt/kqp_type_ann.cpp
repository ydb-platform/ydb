#include "kqp_opt.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>

#include <yql/essentials/core/type_ann/type_ann_core.h>
#include <yql/essentials/core/type_ann/type_ann_impl.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>
#include <yql/essentials/utils/log/log.h>

#include <library/cpp/containers/absl/flat_hash_set.h>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NDq;
using namespace NYql::NNodes;

using TStatus = IGraphTransformer::TStatus;

namespace {

bool ValidateReadSampling(const TCoNameValueTupleList& settingsNode, bool index, TExprContext& ctx) {
    const bool sampling = HasSetting(settingsNode.Ref(), TKqpReadTableSettings::SamplingRateSettingName)
        || HasSetting(settingsNode.Ref(), TKqpReadTableSettings::SamplingSeedSettingName)
        || HasSetting(settingsNode.Ref(), TKqpReadTableSettings::SamplingMemtableStrideSettingName);
    if (!sampling) {
        return true;
    }
    if (index || HasSetting(settingsNode.Ref(), TKqpReadTableSettings::ReverseSettingName)) {
        ctx.AddError(TIssue(ctx.GetPosition(settingsNode.Pos()), index
            ? "Sampling is not supported for index reads"
            : "Sampling is not supported for reverse reads"));
        return false;
    }
    return true;
}

bool RightJoinSideAllowed(const TStringBuf& joinType) {
    return joinType != "LeftOnly" && joinType != "LeftSemi";
}

bool RightJoinSideOptional(const TStringBuf& joinType) {
    return joinType == "Left";
}

const TTypeAnnotationNode* MakeKqpEffectType(TExprContext& ctx) {
    return ctx.MakeType<TResourceExprType>(KqpEffectTag);
}

bool CheckKeyTuple(const TKqlKeyTuple& tuple, const TKikimrTableDescription& tableDesc,
    const TKikimrTableMetadataPtr meta, TExprContext& ctx)
{
    YQL_ENSURE(meta);

    for (ui32 i = 0; i < tuple.ArgCount(); ++i) {
        auto actualType = tuple.Arg(i).Ref().GetTypeAnn();
        YQL_ENSURE(actualType);

        YQL_ENSURE(i < meta->KeyColumnNames.size());
        auto expectedType = tableDesc.GetColumnType(meta->KeyColumnNames[i]);
        YQL_ENSURE(expectedType);

        auto expectedItemType = expectedType->GetKind() == ETypeAnnotationKind::Optional ?
            expectedType->Cast<TOptionalExprType>()->GetItemType() : expectedType;

        auto actualItemType = actualType->GetKind() == ETypeAnnotationKind::Optional ?
            actualType->Cast<TOptionalExprType>()->GetItemType() : actualType;

        if (IsSameAnnotation(*expectedItemType, *actualItemType)) {
            continue;
        }

        ctx.AddError(TIssue(ctx.GetPosition(tuple.Pos()), TStringBuilder()
            << "Table key type mismatch"
            << ", column: " << meta->KeyColumnNames[i]
            << ", table: " << meta->Name
            << ", expected: " << *expectedType
            << ", actual: " << *actualType));

        return false;
    }

    return true;
}

TStatus AnnotateTable(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData)
{
    if (!EnsureArgsCount(*node, 4, ctx)) {
        return TStatus::Error;
    }

    auto* path = node->Child(TKqpTable::idx_Path);
    auto* pathId = node->Child(TKqpTable::idx_PathId);
    auto* sysView = node->Child(TKqpTable::idx_SysView);
    auto* version = node->Child(TKqpTable::idx_Version);

    if (!EnsureAtom(*path, ctx) || !EnsureAtom(*pathId, ctx) || !EnsureAtom(*sysView, ctx) || !EnsureAtom(*version, ctx)) {
        return TStatus::Error;
    }

    if (pathId->Content() == "") {
        node->SetTypeAnn(ctx.MakeType<TVoidExprType>());
        return TStatus::Ok;
    }

    TString tablePath(path->Content());
    auto tableDesc = tablesData.EnsureTableExists(cluster, tablePath, node->Pos(), ctx);
    if (!tableDesc) {
        return TStatus::Error;
    }

    YQL_ENSURE(tableDesc->Metadata);
    auto& meta  = *tableDesc->Metadata;

    if (meta.PathId.ToString() != pathId->Content()) {
        ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::UNEXPECTED, TStringBuilder()
            << "Query compilation, unexpected table id"
            << ", table: " << meta.Name
            << ", expected: " << meta.PathId.ToString()
            << ", actual: " << pathId->Content()));
        return TStatus::Error;
    }

    if (meta.SchemaVersion != FromString<ui64>(version->Content())) {
        ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::UNEXPECTED, TStringBuilder()
            << "Query compilation, unexpected table version"
            << ", table: " << meta.Name
            << ", expected: " << meta.SchemaVersion
            << ", actual: " << version->Content()));
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    return TStatus::Ok;
}

std::pair<TString, const TKikimrTableDescription*> ResolveTable(const TExprNode* kqpTableNode, TExprContext& ctx,
    const TString& cluster, const TKikimrTablesData& tablesData)
{
    if (!EnsureCallable(*kqpTableNode, ctx)) {
        return {"", nullptr};
    }

    if (!TKqpTable::Match(kqpTableNode)) {
        ctx.AddError(TIssue(ctx.GetPosition(kqpTableNode->Pos()), TStringBuilder()
            << "Expected " << TKqpTable::CallableName()));
        return {"", nullptr};
    }

    TString tableName{kqpTableNode->Child(TKqpTable::idx_Path)->Content()};

    auto tableDesc = tablesData.EnsureTableExists(cluster, tableName, kqpTableNode->Pos(), ctx);
    return {std::move(tableName), tableDesc};
}

const TFlowExprType* GetWideRowsType(TExprContext& ctx, const TStructExprType* rowType) {
    YQL_ENSURE(rowType);

    const auto& columns = rowType->GetItems();

    TTypeAnnotationNode::TListType items;
    items.reserve(columns.size());

    for (const auto& column: columns) {
        items.push_back(column->GetItemType());
    }

    auto wideRowType = ctx.MakeType<TMultiExprType>(items);
    return ctx.MakeType<TFlowExprType>(wideRowType);
}

const TFlowExprType* GetBlockRowsType(TExprContext& ctx, const TStructExprType* rowType) {
    YQL_ENSURE(rowType);

    const auto& columns = rowType->GetItems();

    TTypeAnnotationNode::TListType items;
    items.reserve(columns.size());

    for (const auto& column: columns) {
        items.push_back(ctx.MakeType<TBlockExprType>(column->GetItemType()));
    }
    // Last item is height of block
    items.push_back(ctx.MakeType<TScalarExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Uint64)));

    auto blockRowType = ctx.MakeType<TMultiExprType>(items);
    return ctx.MakeType<TFlowExprType>(blockRowType);
}

bool CalcKeyColumnsCount(TExprContext& ctx, const TPositionHandle pos, const TStructExprType& structType,
    const TKikimrTableDescription& tableDesc, const TKikimrTableMetadata& metadata, ui32& keyColumnsCount)
{
    for (auto& keyColumnName : metadata.KeyColumnNames) {
        auto itemIndex = structType.FindItem(keyColumnName);
        if (!itemIndex) {
            break;
        }

        auto itemType = structType.GetItems()[*itemIndex]->GetItemType();
        auto keyColumnType = tableDesc.GetColumnType(keyColumnName);

        if (CanCompare<true>(itemType, keyColumnType) == ECompareOptions::Uncomparable) {
            ctx.AddError(TIssue(ctx.GetPosition(pos), TStringBuilder()
                << "Invalid column type in table lookup, column: " <<  keyColumnName
                << ", expected: " << FormatType(keyColumnType)
                << ", actual: " << FormatType(itemType)));
            return false;
        }

        ++keyColumnsCount;
    }
    return true;
}

TStatus AnnotateReturningList(
    const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    if (!EnsureArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    const auto& columns = node->ChildPtr(TKqlReturningList::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlReturningList::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, TCoAtomList(columns), withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));

    return TStatus::Ok;
}

TStatus AnnotateReadTable(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    const bool readIndex = TKqlReadTableIndex::Match(node.Get());
    if (readIndex && !EnsureArgsCount(*node, 5, ctx)) {
        return TStatus::Error;
    }

    if (!readIndex && !EnsureArgsCount(*node, 4, ctx)) {
        return TStatus::Error;
    }

    if (!ValidateReadSampling(TCoNameValueTupleList(node->ChildPtr(TKqlReadTableBase::idx_Settings)), readIndex, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlReadTableBase::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    YQL_ENSURE(table.second->Metadata, "Expected loaded metadata");

    TKikimrTableMetadataPtr meta;

    if (readIndex) {
        meta = table.second->Metadata->GetIndexMetadata(node->Child(TKqlReadTableIndex::idx_Index)->Content()).first;
        if (!meta) {
            return TStatus::Error;
        }
    } else {
        meta = table.second->Metadata;
    }

    const auto& columns = node->ChildPtr(TKqlReadTableBase::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, TCoAtomList(columns), withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    if (!TKqlKeyRange::Match(node->Child(TKqlReadTableBase::idx_Range))) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqlReadTableBase::idx_Range)->Pos()), "Expected TKqlKeyRange tuple"));
        return TStatus::Error;
    }

    TKqlKeyRange range{node->ChildPtr(TKqlReadTableBase::idx_Range)};

    if (!CheckKeyTuple(range.From(), *table.second, meta, ctx)) {
        return TStatus::Error;
    }

    if (!CheckKeyTuple(range.To(), *table.second, meta, ctx)) {
        return TStatus::Error;
    }

    if (TKqlReadTable::Match(node.Get()) || TKqlReadTableIndex::Match(node.Get())) {
        node->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));
    } else if (TKqpReadTable::Match(node.Get())) {
        node->SetTypeAnn(ctx.MakeType<TFlowExprType>(rowType));
    } else if (TKqpWideReadTable::Match(node.Get())) {
        node->SetTypeAnn(GetWideRowsType(ctx, rowType->Cast<TStructExprType>()));
    } else {
        YQL_ENSURE(false, "Unexpected ReadTable callable: " << node->Content());
    }

    return TStatus::Ok;
}

const TTypeAnnotationNode* GetReadTableRowTypeFullText(TExprContext& ctx, const TKikimrTablesData& tablesData,
    const TString& cluster, const TString& table, TCoAtomList select, bool withSystemColumns)
{
    auto tableDesc = tablesData.EnsureTableExists(cluster, table, select.Pos(), ctx);
    if (!tableDesc) {
        return nullptr;
    }

    TVector<const TItemExprType*> resultItems;
    for (auto item : select) {
        if (item.Value() == NTableIndex::NFulltext::FullTextRelevanceColumn) {
            auto itemType = ctx.MakeType<TItemExprType>(TString(item.Value()), ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Double));
            resultItems.push_back(itemType);
            YQL_ENSURE(itemType->Validate(select.Pos(), ctx));
            if (!itemType->Validate(select.Pos(), ctx)) {
                return nullptr;
            }
            continue;
        }

        auto column = tableDesc->Metadata->Columns.FindPtr(item.Value());
        TString columnName;
        if (column) {
            columnName = column->Name;
        } else {
            if (withSystemColumns && IsKikimrSystemColumn(item.Value())) {
                columnName = TString(item.Value());
            } else {
                ctx.AddError(TIssue(ctx.GetPosition(select.Pos()), TStringBuilder()
                    << "Column not found: " << item.Value()));
                return nullptr;
            }
        }

        auto type = tableDesc->GetColumnType(columnName);
        YQL_ENSURE(type, "No such column: " << columnName);

        auto itemType = ctx.MakeType<TItemExprType>(columnName, type);
        if (!itemType->Validate(select.Pos(), ctx)) {
            return nullptr;
        }
        resultItems.push_back(itemType);
    }

    auto resultType = ctx.MakeType<TStructExprType>(resultItems);
    if (!resultType->Validate(select.Pos(), ctx)) {
        return nullptr;
    }

    return resultType;
}

TStatus AnnotateReadTableFullTextIndexSourceSettings(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster, const TKikimrTablesData& tablesData) {
    if (!EnsureArgsCount(*node, 7, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqpReadTableFullTextIndexSourceSettings::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    const auto& columns = node->ChildPtr(TKqpReadTableFullTextIndexSourceSettings::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqpReadTableFullTextIndexSourceSettings::idx_Index), ctx)) {
        return TStatus::Error;
    }

    auto index = node->Child(TKqpReadTableFullTextIndexSourceSettings::idx_Index)->Content();
    const auto& [indexMeta, indexState] = table.second->Metadata->GetIndexMetadata(index);

    if (!indexMeta) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Index not found"));
        return TStatus::Error;
    }

    if (indexState != TIndexDescription::EIndexState::Ready) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Index is not ready"));
        return TStatus::Error;
    }

    const auto& queryColumns = node->Child(TKqpReadTableFullTextIndexSourceSettings::idx_QueryColumns);
    if (!EnsureTupleOfAtoms(*queryColumns, ctx)) {
        return TStatus::Error;
    }

    auto rowType = GetReadTableRowTypeFullText(
        ctx, tablesData, cluster, table.first, TCoAtomList(columns), false);

    node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));
    return TStatus::Ok;
}

TStatus AnnotateKqpSourceSettings(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    if (!ValidateReadSampling(TCoNameValueTupleList(node->ChildPtr(TKqpReadRangesSourceSettings::idx_Settings)), false, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqpReadRangesSourceSettings::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    const auto& columns = node->ChildPtr(TKqpReadRangesSourceSettings::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, TCoAtomList(columns), withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    auto ranges = node->Child(TKqpReadRangesSourceSettings::idx_RangesExpr);
    if (!TCoVoid::Match(ranges) &&
        !TCoArgument::Match(ranges) &&
        !TCoParameter::Match(ranges) &&
        !TCoRangeFinalize::Match(ranges) &&
        !TDqPhyPrecompute::Match(ranges) &&
        !TKqpTxResultBinding::Match(ranges) &&
        !TKqlKeyRange::Match(ranges))
    {
        ctx.AddError(TIssue(
            ctx.GetPosition(ranges->Pos()),
            TStringBuilder()
                << "Expected KeyRange, Void, Parameter, Argument or RangeFinalize in ranges, but got: "
                << ranges->Content()
        ));
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));
    return TStatus::Ok;
}

TStatus AnnotateSysViewSourceSettings(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData)
{
    auto table = ResolveTable(node->Child(TKqpReadSysViewSourceSettings::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    const auto& columns = node->ChildPtr(TKqpReadSysViewSourceSettings::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, TCoAtomList(columns), false);
    if (!rowType) {
        return TStatus::Error;
    }

    auto ranges = node->Child(TKqpReadSysViewSourceSettings::idx_RangesExpr);
    if (!TCoVoid::Match(ranges) &&
        !TCoArgument::Match(ranges) &&
        !TCoParameter::Match(ranges) &&
        !TCoRangeFinalize::Match(ranges) &&
        !TDqPhyPrecompute::Match(ranges) &&
        !TKqpTxResultBinding::Match(ranges) &&
        !TKqlKeyRange::Match(ranges))
    {
        ctx.AddError(TIssue(
            ctx.GetPosition(ranges->Pos()),
            TStringBuilder()
                << "Expected KeyRange, Void, Parameter, Argument or RangeFinalize in ranges, but got: "
                << ranges->Content()
        ));
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));
    return TStatus::Ok;
}

TStatus AnnotateReadTableRanges(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    bool olapTable = TKqpReadOlapTableRangesBase::Match(node.Get());
    bool index = TKqlReadTableIndexRanges::Match(node.Get());

    size_t argCount = (olapTable || index) ? 6 : 5;

    // prefix
    if (!EnsureMinArgsCount(*node, argCount, ctx) && EnsureMaxArgsCount(*node, argCount + 3, ctx)) {
        return TStatus::Error;
    }

    if (!ValidateReadSampling(TCoNameValueTupleList(node->ChildPtr(TKqlReadTableRangesBase::idx_Settings)), index, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlReadTableRangesBase::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    const auto& columns = node->ChildPtr(TKqlReadTableRangesBase::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, TCoAtomList(columns), withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    auto ranges = node->Child(TKqlReadTableRangesBase::idx_Ranges);
    if (!TCoVoid::Match(ranges) &&
        !TCoArgument::Match(ranges) &&
        !TCoParameter::Match(ranges) &&
        !TCoRangeFinalize::Match(ranges))
    {
        ctx.AddError(TIssue(
            ctx.GetPosition(ranges->Pos()),
            TStringBuilder()
                << "Expected Void, Parameter, Argument or RangeFinalize in ranges, but got: "
                << ranges->Content()
        ));
        return TStatus::Error;
    }

    if (TKqlReadTableRanges::Match(node.Get())) {
        if (node->ChildrenSize() > TKqlReadTableRanges::idx_PredicateExpr) {
            auto& lambda = node->ChildRef(TKqlReadTableRanges::idx_PredicateExpr);
            auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, node->Pos(), withSystemColumns);
            if (!rowType) {
                return TStatus::Error;
            }
            if (!UpdateLambdaAllArgumentsTypes(lambda, {rowType}, ctx)) {
                return IGraphTransformer::TStatus::Error;
            }
            if (!lambda->GetTypeAnn()) {
                return IGraphTransformer::TStatus::Repeat;
            }
        }
        node->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));
    } else if (TKqlReadTableIndexRanges::Match(node.Get())) {
        if (node->ChildrenSize() > TKqlReadTableIndexRanges::idx_PredicateExpr) {
            auto& lambda = node->ChildRef(TKqlReadTableIndexRanges::idx_PredicateExpr);
            auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, node->Pos(), withSystemColumns);
            if (!rowType) {
                return TStatus::Error;
            }
            if (!UpdateLambdaAllArgumentsTypes(lambda, {rowType}, ctx)) {
                return IGraphTransformer::TStatus::Error;
            }
            if (!lambda->GetTypeAnn()) {
                return IGraphTransformer::TStatus::Repeat;
            }
        }
        node->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));
    } else if (TKqpReadTableRanges::Match(node.Get())) {
        node->SetTypeAnn(ctx.MakeType<TFlowExprType>(rowType));
    } else if (TKqpWideReadTableRanges::Match(node.Get())) {
        node->SetTypeAnn(GetWideRowsType(ctx, rowType->Cast<TStructExprType>()));
    } else if (TKqpReadOlapTableRangesBase::Match(node.Get())) {
        if (!EnsureLambda(*node->Child(TKqpReadOlapTableRangesBase::idx_Process), ctx)) {
            return TStatus::Error;
        }

        auto& processLambda = node->ChildRef(TKqpReadOlapTableRangesBase::idx_Process);
        if (!UpdateLambdaAllArgumentsTypes(processLambda, {ctx.MakeType<TFlowExprType>(rowType)}, ctx)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (!processLambda->GetTypeAnn()) {
            return IGraphTransformer::TStatus::Repeat;
        }

        auto processType = processLambda->GetTypeAnn();
        const TTypeAnnotationNode* processRowType;
        if (!EnsureNewSeqType<false, false, true>(node->Pos(), *processType, ctx, &processRowType)) {
            return TStatus::Error;
        }

        if (!EnsureStructType(node->Pos(), *processRowType, ctx)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (TKqpReadOlapTableRanges::Match(node.Get())) {
            node->SetTypeAnn(ctx.MakeType<TFlowExprType>(processRowType));
        } else if (TKqpWideReadOlapTableRanges::Match(node.Get())) {
            node->SetTypeAnn(GetWideRowsType(ctx, processRowType->Cast<TStructExprType>()));
        } else if (TKqpBlockReadOlapTableRanges::Match(node.Get())) {
            node->SetTypeAnn(GetBlockRowsType(ctx, processRowType->Cast<TStructExprType>()));
        } else {
            YQL_ENSURE(false, "Unexpected ReadOlapTable callable." << node->Content());
        }
    } else {
        YQL_ENSURE(false, "Unexpected ReadTableRanges callable." << node->Content());
    }

    return TStatus::Ok;
}

TStatus AnnotateReadTableFullTextIndex(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster, const TKikimrTablesData& tablesData) {
    if (!EnsureArgsCount(*node, 6, ctx)) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Expected 3 arguments for FullTextMatch"));
        return TStatus::Error;
    }

    bool isPhysical = TKqpReadTableFullTextIndex::Match(node.Get());

    auto table = ResolveTable(node->Child(TKqlReadTableFullTextIndex::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqlReadTableFullTextIndex::idx_Index), ctx)) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Expected index name"));
        return TStatus::Error;
    }

    auto [indexMeta, indexState] = table.second->Metadata->GetIndexMetadata(node->Child(TKqlReadTableFullTextIndex::idx_Index)->Content());

    if (!indexMeta) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Index not found"));
        return TStatus::Error;
    }

    if (indexState != TIndexDescription::EIndexState::Ready) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Index is not ready"));
        return TStatus::Error;
    }

    const auto& columns = node->ChildPtr(TKqlReadTableFullTextIndex::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    const auto& queryColumns = node->ChildPtr(TKqlReadTableFullTextIndex::idx_QueryColumns);
    if (!EnsureTupleOfAtoms(*queryColumns, ctx)) {
        return TStatus::Error;
    }

    auto rowType = GetReadTableRowTypeFullText(
        ctx, tablesData, cluster, table.first, TCoAtomList(columns), false);

    if (isPhysical) {
        node->SetTypeAnn(ctx.MakeType<TFlowExprType>(rowType));
    } else {
        node->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));
    }

    return TStatus::Ok;
}

TStatus AnnotateLookupTable(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    const bool isStreamLookup = TKqlStreamLookupTable::Match(node.Get()) || TKqlStreamLookupIndex::Match(node.Get());
    if (isStreamLookup && !EnsureArgsCount(*node, TKqlStreamLookupIndex::Match(node.Get()) ? 5 : 4, ctx)) {
        return TStatus::Error;
    }

    if (!isStreamLookup && !EnsureMinMaxArgsCount(*node, 3, 4, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlLookupTableBase::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqlLookupTableBase::idx_Columns), ctx)) {
        return TStatus::Error;
    }
    TCoAtomList columns{node->ChildPtr(TKqlLookupTableBase::idx_Columns)};

    auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, columns, withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    bool isPhysical = TKqpLookupTable::Match(node.Get());

    const TTypeAnnotationNode* lookupType;
    if (isPhysical) {
        if (!EnsureNewSeqType<false, false, true>(*node->Child(TKqlLookupTableBase::idx_LookupKeys), ctx, &lookupType)) {
            return TStatus::Error;
        }

        if (node->Child(TKqlLookupTableBase::idx_LookupKeys)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Flow) {
            auto streamLookupKeys = Build<TCoFromFlow>(ctx, node->Pos())
                .Input(node->ChildRef(TKqlLookupTableBase::idx_LookupKeys))
                .Done();

            node->ChildRef(TKqpLookupTable::idx_LookupKeys) = streamLookupKeys.Ptr();
            return TStatus::Repeat;
        }
    } else {
        if (!EnsureNewSeqType<false, true, false>(*node->Child(TKqlLookupTableBase::idx_LookupKeys), ctx, &lookupType)) {
            return TStatus::Error;
        }
    }

    YQL_ENSURE(lookupType);

    const TStructExprType* structType = nullptr;
    if (isStreamLookup) {
        TCoNameValueTupleList settingsNode{node->ChildPtr(TKqlStreamLookupTable::Match(node.Get()) ?
            TKqlStreamLookupTable::idx_Settings : TKqlStreamLookupIndex::idx_Settings)};
        auto settings = TKqpStreamLookupSettings::Parse(settingsNode);
        if (settings.Strategy == EStreamLookupStrategyType::LookupJoinRows
            || settings.Strategy == EStreamLookupStrategyType::LookupSemiJoinRows) {

            if (settings.VectorTopColumn) {
                ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "VectorTop is not supported in Join mode"));
                return TStatus::Error;
            }

            if (!EnsureTupleType(node->Pos(), *lookupType, ctx)) {
                return TStatus::Error;
            }

            auto tupleType = lookupType->Cast<TTupleExprType>();
            if (tupleType->GetSize() < 2 || tupleType->GetSize() > 3) {
                ctx.AddError(
                    TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Table stream lookup has unexpected input tuple, expected tuple size 2 or 3, but found %s"
                        << tupleType->GetSize()));
                return TStatus::Error;
            }

            if (!EnsureOptionalType(node->Pos(), *tupleType->GetItems()[1], ctx)) {
                return TStatus::Error;
            }

            auto joinKeyType = tupleType->GetItems()[1]->Cast<TOptionalExprType>()->GetItemType();
            if (!EnsureStructType(node->Pos(), *joinKeyType, ctx)) {
                return TStatus::Error;
            }

            if (!EnsureStructType(node->Pos(), *tupleType->GetItems()[0], ctx)) {
                return TStatus::Error;
            }

            structType = joinKeyType->Cast<TStructExprType>();
            auto leftRowType = tupleType->GetItems()[0]->Cast<TStructExprType>();

            TVector<const TTypeAnnotationNode*> outputTypes;
            outputTypes.push_back(leftRowType);
            outputTypes.push_back(ctx.MakeType<TOptionalExprType>(rowType));
            outputTypes.push_back(ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Uint64));

            rowType = ctx.MakeType<TTupleExprType>(outputTypes);
        } else {
            if (!EnsureStructType(node->Pos(), *lookupType, ctx)) {
                return TStatus::Error;
            }

            structType = lookupType->Cast<TStructExprType>();

            if (settings.VectorTopColumn || settings.VectorTopIndex || settings.VectorTopTarget || settings.VectorTopLimit) {
                if (!settings.VectorTopColumn || !settings.VectorTopIndex || !settings.VectorTopTarget || !settings.VectorTopLimit) {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "VectorTop requires Column, Index, Target and Limit"));
                    return TStatus::Error;
                }
                bool found = false;
                for (const auto& item : columns) {
                    if (item.Value() == settings.VectorTopColumn) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "VectorTopColumn is not in the StreamLookup result column list"));
                    return TStatus::Error;
                }
            }
        }
    } else {
        if (!EnsureStructType(node->Pos(), *lookupType, ctx)) {
            return TStatus::Error;
        }

        structType = lookupType->Cast<TStructExprType>();
    }

    YQL_ENSURE(structType);

    ui32 keyColumnsCount = 0;
    if (TKqlStreamLookupIndex::Match(node.Get())) {
        auto index = node->Child(TKqlStreamLookupIndex::idx_Index);
        if (!EnsureAtom(*index, ctx)) {
            return TStatus::Error;
        }
        auto indexMeta = table.second->Metadata->GetIndexMetadata(index->Content()).first;

        if (!CalcKeyColumnsCount(ctx, node->Pos(), *structType, *table.second, *indexMeta, keyColumnsCount)) {
            return TStatus::Error;
        }

    } else {
        if (!CalcKeyColumnsCount(ctx, node->Pos(), *structType, *table.second, *table.second->Metadata, keyColumnsCount)) {
            return TStatus::Error;
        }
    }

    auto tableDbg = [&]() {
        return TStringBuilder() << "Lookup: " << structType->ToString()
           << ", for table: " << table.second->Metadata->Name;
    };

    if (!keyColumnsCount) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Table lookup has no key columns. " + tableDbg()));
        return TStatus::Error;
    }

    if (structType->GetSize() != keyColumnsCount) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Table lookup contains non-key columns. " + tableDbg()));
        return TStatus::Error;
    }

    if (isPhysical) {
        node->SetTypeAnn(ctx.MakeType<TFlowExprType>(rowType));
    } else {
        node->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));
    }
    return TStatus::Ok;
}

TStatus AnnotateKeyTuple(const TExprNode::TPtr& node, TExprContext& ctx) {
    TVector<const TTypeAnnotationNode*> keyTypes;
    for (const auto& arg : node->ChildrenList()) {
        keyTypes.push_back(arg->GetTypeAnn());
    }

    auto tupleType = ctx.MakeType<TTupleExprType>(keyTypes);
    node->SetTypeAnn(tupleType);
    return TStatus::Ok;
}

TStatus AnnotateFillTable(const TExprNode::TPtr& node, TExprContext& ctx)
{
    if (!EnsureMinMaxArgsCount(*node, 4, 5, ctx)) {  // 4 required + 1 optional (CtasShardingColumns)
        return TStatus::Error;
    }

    const auto* input = node->Child(TKqlFillTable::idx_Input);

    YDB_LOG_ENSURE(input->GetTypeAnn());

    const TTypeAnnotationNode* itemType = nullptr;
    bool isStream = false;
    if (input->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Stream) {
        if (!EnsureStreamType(*input, ctx)) {
            return TStatus::Error;
        }
        itemType = input->GetTypeAnn()->Cast<TStreamExprType>()->GetItemType();
        isStream = true;
    } else {
        if (!EnsureListType(*input, ctx)) {
            return TStatus::Error;
        }
        itemType = input->GetTypeAnn()->Cast<TListExprType>()->GetItemType();
        isStream = false;
    }

    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    if (node->ChildrenSize() > TKqlFillTable::idx_CtasShardingColumns) {
        if (!EnsureTupleOfAtoms(*node->Child(TKqlFillTable::idx_CtasShardingColumns), ctx)) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                "CtasShardingColumns must be a list of column names"));
            return TStatus::Error;
        }
    }

    auto effectType = MakeKqpEffectType(ctx);
    if (isStream) {
        node->SetTypeAnn(ctx.MakeType<TStreamExprType>(effectType));
    } else {
        node->SetTypeAnn(ctx.MakeType<TListExprType>(effectType));
    }

    return TStatus::Ok;
}

TStatus AnnotateUpsertRows(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData)
{
    if (!EnsureMinArgsCount(*node, 4, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlUpsertRowsBase::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqlUpsertRowsBase::idx_Columns), ctx)) {
        return TStatus::Error;
    }
    TCoAtomList columns{node->ChildPtr(TKqlUpsertRowsBase::idx_Columns)};


    auto* input = node->Child(TKqlUpsertRowsBase::idx_Input);

    YQL_ENSURE(
        TKqlUpsertRows::Match(node.Get()) ||
        TKqlUpsertRowsIndex::Match(node.Get()) ||
        TKqlInsertOnConflictUpdateRows::Match(node.Get())
    );

    if (!EnsureListType(*input, ctx)) {
        return TStatus::Error;
    }
    const TTypeAnnotationNode* itemType = input->GetTypeAnn()->Cast<TListExprType>()->GetItemType();

    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    auto rowType = itemType->Cast<TStructExprType>();

    const bool isStructOfRows = rowType->GetSize() == 2 && [&]() {
            THashSet<TStringBuf> names;
            for (const auto& item : rowType->GetItems()) {
                names.insert(item->GetName());
                if (item->GetItemType()->GetKind() != NYql::ETypeAnnotationKind::Struct) {
                    return false;
                }
            }
            return names.contains("new") && names.contains("old");
        }();
    if (isStructOfRows) {
        for (const auto& item : rowType->GetItems()) {
            if (item->GetName() == "new") {
                rowType = item->GetItemType()->Cast<TStructExprType>();
                break;
            }
        }
    }

    for (const auto& column : columns) {
        if (!rowType->FindItem(column.Value())) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "Missing column in input type: " << column.Value()));
            return TStatus::Error;
        }
    }

    for (auto& keyColumnName : table.second->Metadata->KeyColumnNames) {
        const auto& columnInfo = table.second->Metadata->Columns.at(keyColumnName);
        if (!rowType->FindItem(keyColumnName) && !columnInfo.IsDefaultKindDefined()) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_PRECONDITION_FAILED, TStringBuilder()
                << "Missing key column in input type: " << keyColumnName));
            return TStatus::Error;
        }
    }

    TMaybeNode<TCoNameValueTupleList> settings;
    TKqpUpsertRowsSettings upsertSettings;
    if (TKqlUpsertRows::Match(node.Get()) && node->ChildrenSize() > TKqlUpsertRows::idx_Settings) {
        settings = node->ChildPtr(TKqlUpsertRows::idx_Settings);
    }
    if (TKqlUpsertRowsIndex::Match(node.Get()) && node->ChildrenSize() > TKqlUpsertRowsIndex::idx_Settings) {
        settings = node->ChildPtr(TKqlUpsertRowsIndex::idx_Settings);
    }
    if (settings) {
        upsertSettings = TKqpUpsertRowsSettings::Parse(settings.Cast());
    }
    if (!upsertSettings.IsUpdate) {
        for (auto& [name, meta] : table.second->Metadata->Columns) {
            if (meta.IsDefaultFromExpression() && !meta.DefaultExpression->Stored) {
                continue;
            }

            if ((meta.NotNull || meta.SetNotNullInProgress) && !rowType->FindItem(name)) {
                if (table.second->Metadata->IsOlap() && meta.IsDefaultFromLiteral() && !meta.SetNotNullInProgress) {
                    continue;
                }
                if (meta.SetNotNullInProgress) {
                    ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_NO_COLUMN_DEFAULT_VALUE, TStringBuilder()
                        << "Missing column in input: " << name
                        << ". `SET NOT NULL` operation is currently in progress for this column"));
                } else {
                    ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_NO_COLUMN_DEFAULT_VALUE, TStringBuilder()
                        << "Missing not null column in input: " << name
                        << ". All not null columns should be initialized"));
                }
                return TStatus::Error;
            }


            if ((meta.NotNull || meta.SetNotNullInProgress) && rowType->FindItemType(name)->HasOptionalOrNull()) {
                if (rowType->FindItemType(name)->GetKind() != ETypeAnnotationKind::Pg) {
                    if (meta.SetNotNullInProgress) {
                        ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_COLUMN_TYPE, TStringBuilder()
                            << "Can't set optional or NULL value to column: " << name
                            << ". `SET NOT NULL` operation is currently in progress for this column"));
                    } else {
                        ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_COLUMN_TYPE, TStringBuilder()
                            << "Can't set optional or NULL value to not null column: " << name
                            << ". All not null columns should be initialized"));
                    }
                    return TStatus::Error;
                }
            }
        }
    }

    if (TKqlUpsertRowsIndex::Match(node.Get())) {
        Y_ENSURE(!table.second->Metadata->ImplTables.empty());
    }

    auto effectType = MakeKqpEffectType(ctx);
    node->SetTypeAnn(ctx.MakeType<TListExprType>(effectType));
    return TStatus::Ok;
}

TStatus AnnotateInsertRows(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData)
{
    if (!EnsureMinMaxArgsCount(*node, 5, 6, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlInsertRows::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqlInsertRows::idx_Columns), ctx)) {
        return TStatus::Error;
    }
    TCoAtomList columns{node->ChildPtr(TKqlInsertRows::idx_Columns)};

    auto* input = node->Child(TKqlInsertRows::idx_Input);
    if (!EnsureListType(*input, ctx)) {
        return TStatus::Error;
    }

    auto itemType = input->GetTypeAnn()->Cast<TListExprType>()->GetItemType();
    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    auto rowType = itemType->Cast<TStructExprType>();
    for (const auto& column : columns) {
        if (!rowType->FindItem(column.Value())) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "Missing column in input type: " << column.Value()));
            return TStatus::Error;
        }
    }

    for (auto& keyColumnName : table.second->Metadata->KeyColumnNames) {
        if (!rowType->FindItem(keyColumnName)) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_PRECONDITION_FAILED, TStringBuilder()
                << "Missing key column in input type: " << keyColumnName));
            return TStatus::Error;
        }
    }

    for (auto& [name, meta] : table.second->Metadata->Columns) {
        if (meta.IsDefaultFromExpression() && !meta.DefaultExpression->Stored) {
            continue;
        }

        if ((meta.NotNull || meta.SetNotNullInProgress) && !rowType->FindItem(name)) {
            if (table.second->Metadata->IsOlap() && meta.IsDefaultFromLiteral() && !meta.SetNotNullInProgress) {
                continue;
            }
            if (meta.SetNotNullInProgress) {
                ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_NO_COLUMN_DEFAULT_VALUE, TStringBuilder()
                    << "Missing column in input: " << name
                    << ". `SET NOT NULL` operation is currently in progress for this column"));
            } else {
                ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_NO_COLUMN_DEFAULT_VALUE, TStringBuilder()
                    << "Missing not null column in input: " << name
                    << ". All not null columns should be initialized"));
            }
            return TStatus::Error;
        }

        if ((meta.NotNull || meta.SetNotNullInProgress) && rowType->FindItemType(name)->HasOptionalOrNull()) {
            if (rowType->FindItemType(name)->GetKind() != ETypeAnnotationKind::Pg) {
                if (meta.SetNotNullInProgress) {
                    ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_COLUMN_TYPE, TStringBuilder()
                        << "Can't set optional or NULL value to column: " << name
                        << ". `SET NOT NULL` operation is currently in progress for this column"));
                } else {
                    ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_COLUMN_TYPE, TStringBuilder()
                        << "Can't set optional or NULL value to not null column: " << name
                        << ". All not null columns should be initialized"));
                }
                return TStatus::Error;
            }
        }
    }

    if (!EnsureAtom(*node->Child(TKqlInsertRows::idx_OnConflict), ctx)) {
        return TStatus::Error;
    }

    TStringBuf onConflict = node->Child(TKqlInsertRows::idx_OnConflict)->Content();
    if (onConflict != "abort"sv && onConflict != "revert"sv) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
            << "Unsupported insert on-conflict policy `" << onConflict << "`."));
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TListExprType>(MakeKqpEffectType(ctx)));
    return TStatus::Ok;
}

TStatus AnnotateUpdateRows(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData)
{
    if (!EnsureMinArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureMaxArgsCount(*node, 6, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlUpdateRows::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqlUpdateRows::idx_Columns), ctx)) {
        return TStatus::Error;
    }
    TCoAtomList columns{node->ChildPtr(TKqlUpdateRows::idx_Columns)};

    auto* input = node->Child(TKqlUpdateRows::idx_Input);
    if (!EnsureListType(*input, ctx)) {
        return TStatus::Error;
    }

    auto itemType = input->GetTypeAnn()->Cast<TListExprType>()->GetItemType();
    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    auto rowType = itemType->Cast<TStructExprType>();
    for (const auto& column : columns) {
        YQL_ENSURE(rowType->FindItem(column.Value()), "Missing column in input type: " << column.Value());
    }

    for (auto& keyColumnName : table.second->Metadata->KeyColumnNames) {
        if (!rowType->FindItem(keyColumnName)) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_NO_COLUMN_DEFAULT_VALUE, TStringBuilder()
                << "Missing key column in input type: " << keyColumnName));
            return TStatus::Error;
        }
    }

    for (const auto& item : rowType->GetItems()) {
        auto column = table.second->Metadata->Columns.FindPtr(TString(item->GetName()));
        YQL_ENSURE(column);
        if ((column->NotNull || column->SetNotNullInProgress) && item->HasOptionalOrNull()) {
            if (item->GetItemType()->GetKind() != ETypeAnnotationKind::Pg) {
                if (column->SetNotNullInProgress) {
                    ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_COLUMN_TYPE, TStringBuilder()
                        << "Can't set optional or NULL value to column: " << column->Name
                        << ". `SET NOT NULL` operation is currently in progress for this column"));
                } else {
                    ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_COLUMN_TYPE, TStringBuilder()
                        << "Can't set optional or NULL value to not null column: " << column->Name));
                }
                return TStatus::Error;
            }
        }
    }

    node->SetTypeAnn(ctx.MakeType<TListExprType>(MakeKqpEffectType(ctx)));
    return TStatus::Ok;
}

TStatus AnnotateDeleteRows(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData)
{
    if (!EnsureMaxArgsCount(*node, 5, ctx) && !EnsureMinArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlDeleteRowsBase::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    auto* input = node->Child(TKqlDeleteRowsBase::idx_Input);

    YQL_ENSURE(TKqlDeleteRows::Match(node.Get()) || TKqlDeleteRowsIndex::Match(node.Get()));
    if (!EnsureListType(*input, ctx)) {
        return TStatus::Error;
    }
    const TTypeAnnotationNode* itemType = input->GetTypeAnn()->Cast<TListExprType>()->GetItemType();

    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    auto rowType = itemType->Cast<TStructExprType>();
    for (auto& keyColumnName : table.second->Metadata->KeyColumnNames) {
        if (!rowType->FindItem(keyColumnName)) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_PRECONDITION_FAILED, TStringBuilder()
                << "Missing key column in input type: " << keyColumnName));
            return TStatus::Error;
        }
    }

    auto effectType = MakeKqpEffectType(ctx);
    node->SetTypeAnn(ctx.MakeType<TListExprType>(effectType));
    return TStatus::Ok;
}

TStatus AnnotateOlapUnaryLogicOperator(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 1, ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TUnitExprType>());
    return TStatus::Ok;
}

TStatus AnnotateOlapBinaryLogicOperator(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureMinArgsCount(*node, 1, ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TUnitExprType>());
    return TStatus::Ok;
}

bool ValidateOlapFilterConditions(const TExprNode* node, const TStructExprType* itemType, TExprContext& ctx) {
    if (TKqpOlapApply::Match(node) || TKqpOlapUdf::Match(node)) {
        return true;
    } else if (TKqpOlapAnd::Match(node) || TKqpOlapOr::Match(node) || TKqpOlapXor::Match(node) || TKqpOlapNot::Match(node)) {
        bool res = true;
        for (auto arg : node->ChildrenList()) {
            res &= ValidateOlapFilterConditions(arg.Get(), itemType, ctx);
            if (!res) {
                break;
            }
        }
        return res;
    } else if (TKqpOlapFilterUnaryOp::Match(node)) {
        const auto op = node->Child(TKqpOlapFilterUnaryOp::idx_Operator);
        if (!EnsureAtom(*op, ctx)) {
            return false;
        }
        if (!op->IsAtom({"minus", "abs", "not", "size", "exists", "empty", "just"})) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Unexpected OLAP unary operation: " << op->Content()
            ));
            return false;
        }
        return ValidateOlapFilterConditions(node->Child(TKqpOlapFilterUnaryOp::idx_Arg), itemType, ctx);
    } else if (TKqpOlapFilterBinaryOp::Match(node)) {
        const auto op = node->Child(TKqpOlapFilterBinaryOp::idx_Operator);
        if (!EnsureAtom(*op, ctx)) {
            return false;
        }
        if (!op->IsAtom({"eq", "neq", "lt", "lte", "gt", "gte", "string_contains", "starts_with", "ends_with", "+", "-", "*", "/", "%", "??"})) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Unexpected OLAP binary operation: " << op->Content()
            ));
            return false;
        }
        return ValidateOlapFilterConditions(node->Child(TKqpOlapFilterBinaryOp::idx_Left), itemType, ctx)
            && ValidateOlapFilterConditions(node->Child(TKqpOlapFilterBinaryOp::idx_Right), itemType, ctx);
    } else if (TKqpOlapFilterTernaryOp::Match(node)) {
        const auto op = node->Child(TKqpOlapFilterTernaryOp::idx_Operator);
        if (!EnsureAtom(*op, ctx)) {
            return false;
        }
        if (!op->IsAtom("if")) { // TODO: +substring
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Unexpected OLAP ternary operation: " << op->Content()
            ));
            return false;
        }
        return ValidateOlapFilterConditions(node->Child(TKqpOlapFilterTernaryOp::idx_First), itemType, ctx)
            && ValidateOlapFilterConditions(node->Child(TKqpOlapFilterTernaryOp::idx_Second), itemType, ctx)
            && ValidateOlapFilterConditions(node->Child(TKqpOlapFilterTernaryOp::idx_Third), itemType, ctx);
    } else if (TKqpOlapFilterExists::Match(node)) {
        if (!EnsureArgsCount(*node, 1, ctx)) {
            return false;
        }
        auto column = node->Child(TKqpOlapFilterExists::idx_Column);
        if (!EnsureAtom(*column, ctx)) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Expected column in OLAP Exists filter, got: " << column->Content()
            ));
            return false;
        }
        return ValidateOlapFilterConditions(column, itemType, ctx);
    }

    // Column name, validate that it is present in Input node
    if (TCoAtom::Match(node)) {
        if (itemType->FindItem(node->Content())) {
            return true;
        }

        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
            TStringBuilder() << "Missing column in input type: " << node->Content()
        ));

        return false;
    }

    // Null argument for IS NULL/NOT NULL
    if (TCoNull::Match(node)) {
        return true;
    }

    // Incoming parameter
    if (TCoParameter::Match(node)) {
        return true;
    }

    // Any supported literal
    if (TCoDataCtor::Match(node)) {
        return true;
    }

    // SafeCast, the checks about validity should be placed in kqp_opt_phy_olap_filter.cpp
    if (TCoSafeCast::Match(node)) {
        return true;
    }

    if (TKqpOlapJsonValue::Match(node)) {
        return true;
    }

    if (TKqpOlapJsonExists::Match(node)) {
        return true;
    }

    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
        TStringBuilder() << "Expected literal or column as OLAP filter value, got: " << node->Content()
    ));

    return false;
}

TStatus AnnotateOlapProjection(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    auto* olapOperation = node->Child(TKqpOlapProjection::idx_OlapOperation);
    // Exptecting that type annotation is supported for olap operation.
    if (!olapOperation->GetTypeAnn()) {
        return TStatus::Repeat;
    }

    node->SetTypeAnn(olapOperation->GetTypeAnn());
    return TStatus::Ok;
}

TStatus AnnotateOlapProjections(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    auto* input = node->Child(TKqpOlapProjections::idx_Input);
    const TTypeAnnotationNode* inputType;
    if (!EnsureNewSeqType<false, false, true>(*input, ctx, &inputType)) {
        return TStatus::Error;
    }

    if (!EnsureStructType(input->Pos(), *inputType, ctx)) {
        return TStatus::Error;
    }

    // For each `Projection` we want to replace a type annotation for column
    // which associated with a `Projection`.
    // For example: JsonDocument -> UTF8.
    THashMap<TString, const TTypeAnnotationNode*> projectionsTypes;
    const auto* projections = node->Child(TKqpOlapProjections::idx_Projections);
    for (const auto& expr : TExprBase(projections).Cast<TExprList>()) {
        auto projection = TExprBase(expr).Cast<TKqpOlapProjection>();
        const auto projectionTypeAnn = projection.Ptr()->GetTypeAnn();
        // Expecting annotation for projection.
        if (!projectionTypeAnn) {
            return TStatus::Repeat;
        }
        projectionsTypes.emplace(TString(projection.ColumnName()), projectionTypeAnn);
    }

    THashSet<TString> takenColumns;
    TVector<const TItemExprType*> newItemTypes;
    const auto* originalStructType = inputType->Cast<TStructExprType>();
    for (const auto* originalItemType : originalStructType->GetItems()) {
        const auto& itemName = originalItemType->GetName();
        if (projectionsTypes.contains(itemName)) {
            newItemTypes.push_back(ctx.MakeType<TItemExprType>(itemName, projectionsTypes[itemName]));
            takenColumns.insert(TString(itemName));
        } else {
            newItemTypes.push_back(originalItemType);
        }
    }

    for (const auto &projectionType : projectionsTypes) {
        if (!takenColumns.contains(projectionType.first)) {
            newItemTypes.push_back(ctx.MakeType<TItemExprType>(projectionType.first, projectionType.second));
        }
    }

    // Create a final type (Flow(Struct{items}))
    node->SetTypeAnn(ctx.MakeType<TFlowExprType>(ctx.MakeType<TStructExprType>(newItemTypes)));
    return TStatus::Ok;
}

TStatus AnnotateOlapFilter(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    auto* input = node->Child(TKqpOlapFilter::idx_Input);

    const TTypeAnnotationNode* itemType;
    if (!EnsureNewSeqType<false, false, true>(*input, ctx, &itemType)) {
        return TStatus::Error;
    }

    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    if (!ValidateOlapFilterConditions(node->Child(TKqpOlapFilter::idx_Condition), itemType->Cast<TStructExprType>(), ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(input->GetTypeAnn());
    return TStatus::Ok;
}

TStatus AnnotateOlapApplyColumnArg(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2U, ctx)) {
        return TStatus::Error;
    }

    const auto& row = node->Head();
    if (!EnsureType(row, ctx)) {
        return TStatus::Error;
    }
    const auto& rowType = row.GetTypeAnn()->Cast<TTypeExprType>()->GetType();
    if (!EnsureStructType(row.Pos(), *rowType, ctx)) {
        return TStatus::Error;
    }
    const auto& rowStructType = rowType->Cast<TStructExprType>();


    if (!EnsureAtom(node->Tail(), ctx)) {
        return TStatus::Error;
    }
    const auto& columnName = node->Tail().Content();
    if (const auto& columnType = rowStructType->FindItemType(columnName)) {
        node->SetTypeAnn(columnType);
        return TStatus::Ok;
    } else {
        ctx.AddError(TIssue(ctx.GetPosition(node->Tail().Pos()),
            TStringBuilder() << "Missed column: " << columnName
        ));
        return TStatus::Error;
    }
}

TStatus AnnotateOlapApply(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureMinArgsCount(*node, 3U, ctx) || !EnsureMaxArgsCount(*node, 4U, ctx)) {
        return TStatus::Error;
    }
    if (node->ChildrenSize() == 4U) {
        const auto& hint = *node->Child(3);
        if (!hint.IsList() || hint.ChildrenSize() != 4U) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "KqpOlapApply LikeHint must be a list of four atoms"));
            return TStatus::Error;
        }
        for (const auto& atom : hint.Children()) {
            if (!EnsureAtom(*atom, ctx)) {
                return TStatus::Error;
            }
        }
    }

    TExprList args = TExprList(node->Child(TKqpOlapApply::idx_Args));
    std::vector<const NYql::TTypeAnnotationNode*> argTypes;

    for(const auto& arg: args) {
        argTypes.push_back(arg.Ref().GetTypeAnn());
    }

    auto& lambda = node->ChildRef(TKqpOlapApply::idx_Lambda);
    if (!EnsureLambda(*lambda, ctx)) {
        return TStatus::Error;
    }

    if (!UpdateLambdaAllArgumentsTypes(lambda, argTypes, ctx)) {
        return TStatus::Error;
    }

    if (!lambda->GetTypeAnn()) {
        return TStatus::Repeat;
    }

    if (!EnsureAtom(*node->Child(TKqpOlapApply::idx_KernelName), ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(lambda->GetTypeAnn());
    return TStatus::Ok;
}

TStatus AnnotateOlapUdf(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 3U, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqpOlapUdf::idx_KernelName), ctx)) {
        return TStatus::Error;
    }

    auto* outputType = node->Child(TKqpOlapUdf::idx_OutputType);
    if (!EnsureType(*outputType, ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(outputType->GetTypeAnn()->Cast<TTypeExprType>()->GetType());
    return TStatus::Ok;
}

bool ValidateOlapJsonOperation(const TExprNode::TPtr& node, TExprContext& ctx) {
    auto column = node->Child(TKqpOlapJsonOperationBase::idx_Column);
    if (!EnsureAtom(*column, ctx)) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
            TStringBuilder() << "Expected column name in OLAP JSON function, got: " << column->Content()
        ));
        return false;
    }
    auto path = node->Child(TKqpOlapJsonOperationBase::idx_Path);
    auto pathTypeAnn = path->GetTypeAnn();
    if (pathTypeAnn->GetKind() != ETypeAnnotationKind::Data || pathTypeAnn->Cast<TDataExprType>()->GetSlot() != EDataSlot::Utf8) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
            TStringBuilder() << "Expected Utf8 as path in OLAP JSON function, got: " << path->Content()
        ));
        return false;
    }
    return true;
}

TStatus AnnotateOlapJsonValue(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    if (!ValidateOlapJsonOperation(node, ctx)) {
        return TStatus::Error;
    }

    auto returningTypeArg = node->Child(TKqpOlapJsonValue::idx_ReturningType);

    const auto* returningTypeAnn = returningTypeArg->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
    if (!EnsureDataType(returningTypeArg->Pos(), *returningTypeAnn, ctx)) {
        return TStatus::Error;
    }
    EDataSlot resultSlot = returningTypeAnn->Cast<TDataExprType>()->GetSlot();

    if (!IsDataTypeNumeric(resultSlot)
        && !IsDataTypeDate(resultSlot)
        && resultSlot != EDataSlot::Utf8
        && resultSlot != EDataSlot::String
        && resultSlot != EDataSlot::Bool)
    {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Returning argument of KqpOlapJsonValue callable supports only Utf8, String, Bool, date and numeric types"));
        return TStatus::Error;
    }

    const TTypeAnnotationNode* resultType = ctx.MakeType<TDataExprType>(resultSlot);
    node->SetTypeAnn(ctx.MakeType<TOptionalExprType>(resultType));
    return TStatus::Ok;
}

TStatus AnnotateOlapJsonExists(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    if (!ValidateOlapJsonOperation(node, ctx)) {
        return TStatus::Error;
    }

    const TTypeAnnotationNode* resultType = ctx.MakeType<TDataExprType>(EDataSlot::Bool);
    node->SetTypeAnn(ctx.MakeType<TOptionalExprType>(resultType));
    return TStatus::Ok;
}

TStatus AnnotateOlapAgg(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    auto* input = node->Child(TKqpOlapAgg::idx_Input);

    const TTypeAnnotationNode* itemType;
    if (!EnsureNewSeqType<false, false, true>(*input, ctx, &itemType)) {
        return TStatus::Error;
    }

    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    auto structType = itemType->Cast<TStructExprType>();

    if (!EnsureTuple(*node->Child(TKqpOlapAgg::idx_Aggregates), ctx)) {
        return TStatus::Error;
    }

    TVector<const TItemExprType*> aggTypes;
    for (auto agg : node->Child(TKqpOlapAgg::idx_Aggregates)->ChildrenList()) {
        auto aggName = agg->Child(TKqpOlapAggOperation::idx_Name);
        auto opType = agg->Child(TKqpOlapAggOperation::idx_Type);
        auto colName = agg->Child(TKqpOlapAggOperation::idx_Column);
        if (!EnsureAtom(*opType, ctx)) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Expected operation type in OLAP aggregation, got: " << opType->Content()
            ));
            return TStatus::Error;
        }
        if (!EnsureAtom(*colName, ctx)) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Expected column name in OLAP aggregation, got: " << colName->Content()
            ));
            return TStatus::Error;
        }
        if (!EnsureAtom(*aggName, ctx)) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Expected aggregate column generated name in OLAP aggregation, got: " << aggName->Content()
            ));
            return TStatus::Error;
        }
        if (opType->Content() == "count") {
            aggTypes.push_back(ctx.MakeType<TItemExprType>(aggName->Content(), ctx.MakeType<TDataExprType>(EDataSlot::Uint64)));
        } else if (opType->Content() == "sum") {
            auto colType = structType->FindItemType(colName->Content());
            const TTypeAnnotationNode* resultType = nullptr;
            if(!GetSumResultType(node->Pos(), *colType, resultType, ctx)) {
                ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                    TStringBuilder() << "Unsupported type: " << FormatType(colType) << ". Expected Data or Optional of Data or Null."));
                return TStatus::Error;
            }
            aggTypes.push_back(ctx.MakeType<TItemExprType>(aggName->Content(), resultType));
        } else if (opType->Content() == "min" || opType->Content() == "max" || opType->Content() == "some") {
            auto colType = structType->FindItemType(colName->Content());
            aggTypes.push_back(ctx.MakeType<TItemExprType>(aggName->Content(), colType));
        } else {
            ctx.AddError(TIssue(
                ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Unsupported operation type in OLAP aggregation, got: " << opType->Content()
            ));
            return TStatus::Error;
        }
    }

    if (!EnsureTuple(*node->Child(TKqpOlapAgg::idx_KeyColumns), ctx)) {
        return TStatus::Error;
    }
    for (auto keyCol : node->Child(TKqpOlapAgg::idx_KeyColumns)->ChildrenList()) {
        if (!EnsureAtom(*keyCol, ctx)) {
            ctx.AddError(TIssue(
                ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Expected column name in OLAP key columns, got: " << keyCol->Content()
            ));
            return TStatus::Error;
        }
        aggTypes.push_back(ctx.MakeType<TItemExprType>(keyCol->Content(), structType->FindItemType(keyCol->Content())));
    }

    node->SetTypeAnn(MakeSequenceType(input->GetTypeAnn()->GetKind(), *ctx.MakeType<TStructExprType>(aggTypes), ctx));
    return TStatus::Ok;
}

TStatus AnnotateOlapDistinct(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    auto* input = node->Child(TKqpOlapDistinct::idx_Input);

    const TTypeAnnotationNode* itemType;
    if (!EnsureNewSeqType<false, false, true>(*input, ctx, &itemType)) {
        return TStatus::Error;
    }

    if (!EnsureStructType(input->Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    auto structType = itemType->Cast<TStructExprType>();

    auto* key = node->Child(TKqpOlapDistinct::idx_Key);
    if (!EnsureAtom(*key, ctx)) {
        ctx.AddError(TIssue(
            ctx.GetPosition(node->Pos()),
            TStringBuilder() << "Expected column name atom in OLAP distinct, got: " << key->Content()
        ));
        return TStatus::Error;
    }

    const TStringBuf keyName = key->Content();
    const TTypeAnnotationNode* keyItemType = structType->FindItemType(keyName);
    if (!keyItemType) {
        const auto inputPtr = node->ChildPtr(TKqpOlapDistinct::idx_Input);
        for (const auto& projNode : FindNodes(inputPtr, [&](const TExprNode::TPtr& n) {
                if (!TKqpOlapProjection::Match(n.Get())) {
                    return false;
                }
                const auto proj = TExprBase(n).Cast<TKqpOlapProjection>();
                return TString(proj.ColumnName()) == TString(keyName);
            })) {
            if (const auto* ta = projNode->GetTypeAnn().Get()) {
                keyItemType = ta;
                break;
            }
        }
        if (!keyItemType) {
            for (const auto& projsNode : FindNodes(inputPtr, [&](const TExprNode::TPtr& n) { return TKqpOlapProjections::Match(n.Get()); })) {
                const auto* projections = projsNode->Child(TKqpOlapProjections::idx_Projections);
                for (const auto& expr : TExprBase(projections).Cast<TExprList>()) {
                    if (!TKqpOlapProjection::Match(expr.Raw())) {
                        continue;
                    }
                    const auto proj = TExprBase(expr).Cast<TKqpOlapProjection>();
                    if (TString(proj.ColumnName()) != TString(keyName)) {
                        continue;
                    }
                    if (const auto* ta = expr.Raw()->GetTypeAnn().Get()) {
                        keyItemType = ta;
                        break;
                    }
                }
                if (keyItemType) {
                    break;
                }
            }
        }
        if (!keyItemType) {
            // Fallback when the DISTINCT key is a SELECT alias, but the pushed JSON_VALUE projection is still named
            // after the source JSON column (the alias-projection rewrite did not run). Use that projection's type
            // only when exactly one JSON_VALUE lives under KqpOlapProjection; JSON_VALUE inside a pushed filter
            // (KqpOlapFilter) must not make the key ambiguous.
            TExprNode::TListType projectionJsonVals;
            for (const auto& projNode : FindNodes(inputPtr, [](const TExprNode::TPtr& n) { return TKqpOlapProjection::Match(n.Get()); })) {
                const auto& op = projNode->ChildRef(TKqpOlapProjection::idx_OlapOperation);
                if (TKqpOlapJsonValue::Match(op.Get())) {
                    projectionJsonVals.push_back(op);
                }
            }
            if (projectionJsonVals.size() == 1) {
                if (const auto* ta = projectionJsonVals.front()->GetTypeAnn().Get()) {
                    keyItemType = ta;
                }
            }
        }
    }
    if (!keyItemType) {
        ctx.AddError(TIssue(
            ctx.GetPosition(key->Pos()),
            TStringBuilder() << "OLAP DISTINCT key '" << keyName
                << "' is neither a stored column nor a pushed OLAP projection output. "
                << "Alias the DISTINCT expression `AS " << keyName << "`, enable "
                << "PRAGMA kikimr.OptEnableOlapPushdownProjections and make sure OptForceOlapPushdownDistinct names that alias."
        ));
        return TStatus::Error;
    }

    TVector<const TItemExprType*> outFields;
    outFields.push_back(ctx.MakeType<TItemExprType>(TString{keyName}, keyItemType));

    node->SetTypeAnn(MakeSequenceType(input->GetTypeAnn()->GetKind(), *ctx.MakeType<TStructExprType>(outFields), ctx));
    return TStatus::Ok;
}


TStatus AnnotateOlapExtractMembers(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    const TTypeAnnotationNode* nodeItemType = nullptr;
    if (!EnsureNewSeqType<true>(node->Head(), ctx, &nodeItemType)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!EnsureStructType(node->Head().Pos(), *nodeItemType, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    const auto structType = nodeItemType->Cast<TStructExprType>();
    TVector<const TItemExprType*> resItems;
    for (auto& x : node->Tail().Children()) {
        YQL_ENSURE(x->IsAtom());
        auto pos = NYql::NTypeAnnImpl::FindOrReportMissingMember(x->Content(), node->Head().Pos(), *structType, ctx);
        if (!pos) {
            return IGraphTransformer::TStatus::Error;
        }

        resItems.push_back(structType->GetItems()[*pos]);
    }

    const auto resItemType = ctx.MakeType<TStructExprType>(resItems);
    if (!resItemType->Validate(node->Pos(), ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    node->SetTypeAnn(MakeSequenceType(node->Head().GetTypeAnn()->GetKind(), *resItemType, ctx));
    return IGraphTransformer::TStatus::Ok;
}

TStatus AnnotateKqpTxInternalBinding(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    auto* kind = node->Child(TKqpTxInternalBinding::idx_Kind);
    if (!EnsureAtom(*kind, ctx)) {
        return TStatus::Error;
    }

    if (kind->IsAtom("Unspecified")) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "Unspecified internal binding kind"));
        return TStatus::Error;
    }

    auto* type = node->Child(TKqpTxInternalBinding::idx_Type);
    if (!EnsureType(*type, ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(type->GetTypeAnn()->Cast<TTypeExprType>()->GetType());
    return TStatus::Ok;
}

TStatus AnnotateKqpTxResultBinding(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    auto* txIndex = node->Child(TKqpTxResultBinding::idx_TxIndex);
    auto* txResultIndex = node->Child(TKqpTxResultBinding::idx_ResultIndex);
    if (!EnsureAtom(*txIndex, ctx) || !EnsureAtom(*txResultIndex, ctx)) {
        return TStatus::Error;
    }

    auto* type = node->Child(TKqpTxResultBinding::idx_Type);
    if (!EnsureType(*type, ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(type->GetTypeAnn()->Cast<TTypeExprType>()->GetType());
    return TStatus::Ok;
}

TStatus AnnotateKqpPhysicalTx(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 4, ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    return TStatus::Ok;
}

TStatus AnnotateKqpPhysicalQuery(const TExprNode::TPtr& node, TExprContext& ctx, const TKikimrConfiguration& config) {
    if (!EnsureArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    if (!config.StreamingAggregationStateTablePath.Get().GetOrElse("").empty()) {
        ui32 stateTableAggregations = 0;
        if (const auto extraAggregation = FindNode(node, [&](const TExprNode::TPtr& expr) {
            if (const auto aggregation = TMaybeNode<TKqpStreamingAggregation>(expr)) {
                const auto stateTablePath = GetSetting(aggregation.Cast().Settings().Ref(), "state_table_path");
                return stateTablePath && !stateTablePath->Tail().Content().empty() && ++stateTableAggregations > 1;
            }
            return false;
        })) {
            ctx.AddError(TIssue(ctx.GetPosition(extraAggregation->Pos()),
                "At most one streaming aggregation with a state table is allowed per query"));
            return TStatus::Error;
        }
    }

    // We need to infer the type of physical query for RBO at this time
    if (config.GetEnableNewRBO()) {
        TKqpPhysicalQuery query(node);

        // Check the transactions, if any of them has effects, return the list of effects type
        bool hasEffects = false;

        for (auto tx : query.Transactions()) {
            auto settings = TKqpPhyTxSettings::Parse(tx);
            if (settings.WithEffects) {
                hasEffects = true;
            }
        }

        if (!hasEffects && query.Results().Size()){
            auto type = query.Results().Item(0).Ptr()->GetTypeAnn();
            node->SetTypeAnn(type);
        } else {
            node->SetTypeAnn(ctx.MakeType<TListExprType>(MakeKqpEffectType(ctx)));
        }
    }
    else {
        node->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    }
    return TStatus::Ok;
}

TStatus AnnotateWriteConstraint(const TExprNode::TPtr& node, TExprContext& ctx) {
    Y_UNUSED(ctx);

    auto* input = node->Child(TKqpWriteConstraint::idx_Input);
    if (!input->GetTypeAnn()) {
        return TStatus::Repeat;
    }

    node->SetTypeAnn(input->GetTypeAnn());
    return TStatus::Ok;
}

TStatus AnnotateSequencer(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData)
{
    auto& input = node->ChildRef(TKqlSequencer::idx_Input);

    const TStructExprType *rowType = nullptr;

    auto inputType = input->GetTypeAnn();
    if (inputType->GetKind() == ETypeAnnotationKind::List) {
        auto listType = inputType->Cast<TListExprType>();
        auto itemType = listType->GetItemType();
        if (itemType->GetKind() == ETypeAnnotationKind::Struct) {
          rowType = itemType->Cast<TStructExprType>();
        }
    } else if (inputType->GetKind() == ETypeAnnotationKind::Stream) {
        auto streamType = inputType->Cast<TStreamExprType>();
        auto itemType = streamType->GetItemType();
        if (itemType->GetKind() == ETypeAnnotationKind::Struct) {
          rowType = itemType->Cast<TStructExprType>();
        }
    }

    auto resolveResult = ResolveTable(node->Child(TKqlSequencer::idx_Table), ctx, cluster, tablesData);
    if (!resolveResult.second) {
        return TStatus::Error;
    }

    auto table = resolveResult.second;
    YQL_ENSURE(rowType);
    absl::flat_hash_set<TString, THash<TString>> columnsToGenerate;
    TCoAtomList generatedOnWriteColumns (node->Child(TKqlSequencer::idx_DefaultConstraintColumns));
    for(const auto& col : generatedOnWriteColumns) {
        auto [_, inserted] = columnsToGenerate.emplace(TString(col.Value()));
        YQL_ENSURE(inserted, "unexpected duplicates in the names of columns.");
    }

    TVector<const TItemExprType *> seqRowTypeItems = rowType->GetItems();
    for (auto &column : columnsToGenerate) {
        const auto* columnMeta = table->Metadata->Columns.FindPtr(column);
        if (!columnMeta) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_REQUEST,
                TStringBuilder() << "Cannot generate a default value for unknown column: " << column
                    << " in table: " << table->Metadata->Name));
            return TStatus::Error;
        }

        if (columnMeta->NotNull && columnMeta->IsDefaultFromLiteral() && columnMeta->DefaultFromLiteral.value().has_null_flag_value()) {
            ctx.AddError(YqlIssue(ctx.GetPosition(node->Pos()), TIssuesIds::KIKIMR_BAD_COLUMN_TYPE,
                TStringBuilder() << "NULL value violates not null constraint for column: " << column
                    << " in table: " << table->Metadata->Name));
            return TStatus::Error;
        }

        auto columnType = table->GetColumnType(column);
        YQL_ENSURE(columnType);
        seqRowTypeItems.push_back(
            ctx.MakeType<TItemExprType>(column, columnType));
    }

    const TTypeAnnotationNode *expectedRowType =
        ctx.MakeType<TStructExprType>(seqRowTypeItems);

    auto listSeqType = ctx.MakeType<TListExprType>(expectedRowType);
    node->SetTypeAnn(listSeqType);

    return TStatus::Ok;
}

TStatus AnnotateKqpPredicateClosure(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    auto* argsType = node->Child(TKqpPredicateClosure::idx_ArgsType);

    if (!EnsureType(*argsType, ctx)) {
        return TStatus::Error;
    }
    auto argTypesTupleRaw = argsType->GetTypeAnn()->Cast<TTypeExprType>()->GetType();

    if (!EnsureTupleType(node->Pos(), *argTypesTupleRaw, ctx)) {
        return TStatus::Error;
    }
    auto argTypesTuple = argTypesTupleRaw->Cast<TTupleExprType>();

    const auto& argTypeItems = argTypesTuple->GetItems();

    // The first argument is a row, the rest ones are external values (e.g. results of `KqpOlapJsonValue`) of any computable type.
    if (!argTypeItems.empty() && !EnsureStructType(node->Pos(), *argTypeItems.front(), ctx)) {
        return TStatus::Error;
    }

    std::vector<const TTypeAnnotationNode*> argTypes;
    argTypes.reserve(argTypeItems.size());

    for (const auto& argTypeRaw : argTypeItems) {
        if (!EnsureComputableType(node->Pos(), *argTypeRaw, ctx)) {
            return TStatus::Error;
        }
        argTypes.push_back(argTypeRaw);
    }

    auto& lambda = node->ChildRef(TKqpPredicateClosure::idx_Lambda);
    if (!EnsureLambda(*lambda, ctx)) {
        return TStatus::Error;
    }

    if (!UpdateLambdaAllArgumentsTypes(lambda, argTypes, ctx)) {
        return TStatus::Error;
    }

    if (!lambda->GetTypeAnn()) {
        return TStatus::Repeat;
    }

    node->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    return TStatus::Ok;
}

TStatus AnnotateKqpProgram(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureMinMaxArgsCount(*node, 2, 3, ctx)) {
        return TStatus::Error;
    }

    auto* argsType = node->Child(TKqpProgram::idx_ArgsType);

    if (!EnsureType(*argsType, ctx)) {
        return TStatus::Error;
    }
    auto argTypesTupleRaw = argsType->GetTypeAnn()->Cast<TTypeExprType>()->GetType();

    if (!EnsureTupleType(node->Pos(), *argTypesTupleRaw, ctx)) {
        return TStatus::Error;
    }
    auto argTypesTuple = argTypesTupleRaw->Cast<TTupleExprType>();

    std::vector<const TTypeAnnotationNode*> argTypes;
    argTypes.reserve(argTypesTuple->GetSize());

    for (const auto& argTypeRaw : argTypesTuple->GetItems()) {
        if (!EnsureStreamType(node->Pos(), *argTypeRaw, ctx)) {
            return TStatus::Error;
        }
        argTypes.push_back(argTypeRaw);
    }

    auto& lambda = node->ChildRef(TKqpProgram::idx_Lambda);
    if (!EnsureLambda(*lambda, ctx)) {
        return TStatus::Error;
    }

    if (node->ChildrenSize() > TKqpProgram::idx_ArgsConstraints) {
        auto* argsConstraints = node->Child(TKqpProgram::idx_ArgsConstraints);
        if (!EnsureTupleOfAtoms(*argsConstraints, ctx) ||
            !EnsureTupleSize(*argsConstraints, argTypes.size(), ctx))
        {
            return TStatus::Error;
        }
    }

    if (!UpdateLambdaAllArgumentsTypes(lambda, argTypes, ctx)) {
        return TStatus::Error;
    }

    if (!lambda->GetTypeAnn()) {
        return TStatus::Repeat;
    }

    node->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    return TStatus::Ok;
}

TStatus AnnotateKqpEnsure(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 4, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureComputable(node->Head(), ctx)) {
        return TStatus::Error;
    }

    const TDataExprType* dataType;
    bool isOptional;
    if (!EnsureDataOrOptionalOfData(*node->Child(TKqpEnsure::idx_Predicate), isOptional, dataType, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureSpecificDataType(node->Child(TKqpEnsure::idx_Predicate)->Pos(), *dataType, EDataSlot::Bool, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqpEnsure::idx_IssueCode), ctx)) {
        return TStatus::Error;
    }

    ui64 code;
    if (!TryFromString(node->Child(TKqpEnsure::idx_IssueCode)->Content(), code)) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
            << "Issue code expected to be an integer: " << node->Child(TKqpEnsure::idx_IssueCode)->Content()));
        return TStatus::Error;
    }

    const auto* message = node->Child(TKqpEnsure::idx_Message);
    if (message->GetTypeAnn()->GetKind() != ETypeAnnotationKind::Data) {
        ctx.AddError(TIssue(ctx.GetPosition(message->Pos()), TStringBuilder()
            << "Expected Utf8, but got: " << *message->GetTypeAnn()));
        return TStatus::Error;
    }

    if (const auto dataSlot = message->GetTypeAnn()->Cast<TDataExprType>()->GetSlot(); dataSlot != EDataSlot::Utf8) {
        ctx.AddError(TIssue(ctx.GetPosition(message->Pos()), TStringBuilder()
            << "Expected Utf8, but got: " << *message->GetTypeAnn()));
        return TStatus::Error;
    }

    node->SetTypeAnn(node->Head().GetTypeAnn());
    return TStatus::Ok;
}

TStatus AnnotateKqpLockAndCheck(
        const TExprNode::TPtr& node,
        TExprContext& ctx,
        const TString& cluster,
        const TKikimrTablesData& tablesData) {
    if (!EnsureArgsCount(*node, 3, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureCallable(*node->Child(TKqpLockAndCheck::idx_Input), ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqpLockAndCheck::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
            << "Unknown table in KqpLockAndCheck."));
        return TStatus::Error;
    }

    const TTypeAnnotationNode* inputType = node->ChildRef(TKqpLockAndCheck::idx_Input)->GetTypeAnn();
    const TTypeAnnotationNode* itemType = inputType->Cast<TListExprType>()->GetItemType();

    for (const auto& column : itemType->Cast<TStructExprType>()->GetItems()) {
        if (!table.second->Metadata->Columns.contains(column->GetName())) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "Unknown column in KqpLockAndCheck: `" << column->GetName() << "`."));
            return TStatus::Error;
        }
    }

    auto& filterLambda = node->ChildRef(TKqpLockAndCheck::idx_Lambda);
    if (!EnsureLambda(*filterLambda, ctx)) {
        return TStatus::Error;
    }

    if (!UpdateLambdaAllArgumentsTypes(filterLambda, {itemType}, ctx)) {
        return TStatus::Error;
    }

    if (const auto filterLambdaType = filterLambda->GetTypeAnn()) {
        if (filterLambdaType->GetKind() != ETypeAnnotationKind::Data) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "KqpLockAndCheck lambda bad annotation kind."));
            return TStatus::Error;
        }
        auto dataExprType = filterLambdaType->Cast<TDataExprType>();
        if (dataExprType->GetSlot() != EDataSlot::Bool) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "KqpLockAndCheck lambda return type is not Bool."));
            return TStatus::Error;
        }
    } else {
        return TStatus::Repeat;
    }

    node->SetTypeAnn(inputType);
    return TStatus::Ok;
}


TStatus AnnotateKqpStreamEnumerate(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 1, ctx)) {
        return TStatus::Error;
    }

    const TTypeAnnotationNode* inputType = node->Child(0)->GetTypeAnn();
    if (!inputType) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(0)->Pos()), "KqpStreamEnumerate: input has no type"));
        return TStatus::Error;
    }

    const TTypeAnnotationNode* itemType = nullptr;
    const auto kind = inputType->GetKind();
    switch (kind) {
        case ETypeAnnotationKind::List:   itemType = inputType->Cast<TListExprType>()->GetItemType(); break;
        case ETypeAnnotationKind::Flow:   itemType = inputType->Cast<TFlowExprType>()->GetItemType(); break;
        case ETypeAnnotationKind::Stream: itemType = inputType->Cast<TStreamExprType>()->GetItemType(); break;
        default:
            ctx.AddError(TIssue(ctx.GetPosition(node->Child(0)->Pos()), TStringBuilder()
                << "KqpStreamEnumerate: expected List, Flow or Stream, but got: " << *inputType));
            return TStatus::Error;
    }

    const auto* rankType = ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
    const auto* pairType = ctx.MakeType<TTupleExprType>(TTypeAnnotationNode::TListType{rankType, itemType});

    const TTypeAnnotationNode* resultType = nullptr;
    switch (kind) {
        case ETypeAnnotationKind::List:   resultType = ctx.MakeType<TListExprType>(pairType); break;
        case ETypeAnnotationKind::Flow:   resultType = ctx.MakeType<TFlowExprType>(pairType); break;
        case ETypeAnnotationKind::Stream: resultType = ctx.MakeType<TStreamExprType>(pairType); break;
        default: Y_ABORT("unreachable");
    }

    node->SetTypeAnn(resultType);
    return TStatus::Ok;
}

TStatus AnnotateFulltextOptionsError(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 3, ctx)
        || !EnsureStringOrUtf8Type(*node->Child(TKqpFulltextOptionsError::idx_DefaultOperator), ctx)
        || !EnsureStringOrUtf8Type(*node->Child(TKqpFulltextOptionsError::idx_MinimumShouldMatch), ctx)
        || !EnsureSpecificDataType(*node->Child(TKqpFulltextOptionsError::idx_HasTerms), EDataSlot::Bool, ctx)) {
        return TStatus::Error;
    }
    node->SetTypeAnn(ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Utf8)));
    return TStatus::Ok;
}

TStatus AnnotateFulltextAnalyze(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (node->ChildrenSize() != 3 && node->ChildrenSize() != 5) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "FulltextAnalyze requires 3 or 5 arguments"));
        return TStatus::Error;
    }

    // First argument: text (String, Utf8, Json, or JsonDocument — same payload as string for analyzers / tokenize)
    const auto* textArg = node->Child(0);
    if (!EnsureComputable(*textArg, ctx)) {
        return TStatus::Error;
    }

    const TDataExprType* textDataType;
    bool isOptional;
    if (!EnsureDataOrOptionalOfData(*textArg, isOptional, textDataType, ctx)) {
        return TStatus::Error;
    }

    const auto textSlot = textDataType->GetSlot();
    switch (textSlot) {
        case EDataSlot::String:
        case EDataSlot::Utf8:
        case EDataSlot::Json:
        case EDataSlot::JsonDocument:
            break;
        default:
            ctx.AddError(TIssue(ctx.GetPosition(textArg->Pos()), TStringBuilder()
            << "Expected String, Utf8, Json, or JsonDocument for text argument, but got: " << *textArg->GetTypeAnn()));
            return TStatus::Error;
    }

    // Second argument: settings (should be String - serialized proto)
    const auto* settingsArg = node->Child(1);
    if (!EnsureComputable(*settingsArg, ctx)) {
        return TStatus::Error;
    }

    const TDataExprType* settingsDataType;
    if (!EnsureDataOrOptionalOfData(*settingsArg, isOptional, settingsDataType, ctx)) {
        return TStatus::Error;
    }

    if (settingsDataType->GetSlot() != EDataSlot::String) {
        ctx.AddError(TIssue(ctx.GetPosition(settingsArg->Pos()), TStringBuilder()
            << "Expected String for settings argument, but got: " << *settingsArg->GetTypeAnn()));
        return TStatus::Error;
    }

    // Third argument: the numeric EIndexMode as an atom.
    const auto* modeArg = node->Child(2);
    if (!EnsureAtom(*modeArg, ctx)) {
        return TStatus::Error;
    }

    if (node->ChildrenSize() == 5) {
        if ((textSlot != EDataSlot::String && textSlot != EDataSlot::Utf8)
            || modeArg->Content() != ToString(static_cast<ui32>(NFulltext::EIndexMode::FulltextQuery)))
        {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "String patterns require String or Utf8 text and FulltextQuery mode"));
            return TStatus::Error;
        }
        const auto* patternMode = node->Child(3);
        if (!EnsureAtom(*patternMode, ctx)) {
            return TStatus::Error;
        }
        const auto mode = patternMode->Content();
        if (mode != "LIKE" && mode != "ILIKE" && mode != "EXACT" && mode != "STARTS_WITH"
            && mode != "ENDS_WITH" && mode != "CONTAINS" && mode != "REGEX" && mode != "REGEX_EXACT")
        {
            ctx.AddError(TIssue(ctx.GetPosition(patternMode->Pos()), "Unknown string pattern mode"));
            return TStatus::Error;
        }
        const auto* escape = node->Child(4);
        if (!escape->IsCallable("String") || escape->ChildrenSize() != 1 || !escape->Head().IsAtom()
            || escape->Head().Content().size() > 1)
        {
            ctx.AddError(TIssue(ctx.GetPosition(escape->Pos()), "Expected an optional single-byte LIKE escape as a String literal"));
            return TStatus::Error;
        }
    }

    // Return type: List<Struct<__ydb_token:String or Utf8,__ydb_freq:Uint32>>
    const EDataSlot tokenSlot = (textSlot == EDataSlot::Json || textSlot == EDataSlot::JsonDocument) ? EDataSlot::String : textSlot;
    auto stringType = ctx.MakeType<TDataExprType>(tokenSlot);
    TVector<const TItemExprType*> rowItems;
    rowItems.push_back(ctx.MakeType<TItemExprType>(NTableIndex::NFulltext::TokenColumn, stringType));
    rowItems.push_back(ctx.MakeType<TItemExprType>(NTableIndex::NFulltext::FreqColumn, ctx.MakeType<TDataExprType>(EDataSlot::Uint32)));
    auto rowType = ctx.MakeType<TStructExprType>(rowItems);
    auto listType = ctx.MakeType<TListExprType>(rowType);
    node->SetTypeAnn(listType);

    return TStatus::Ok;
}

TStatus AnnotateSequencerConnection(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    if (!EnsureArgsCount(*node, 5, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureCallable(*node->Child(TKqpCnSequencer::idx_Output), ctx)) {
        return TStatus::Error;
    }

    if (!TDqOutput::Match(node->Child(TKqpCnSequencer::idx_Output))) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TDqCnMerge::idx_Output)->Pos()),
            TStringBuilder() << "Expected " << TDqOutput::CallableName()));
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqpCnSequencer::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqpCnSequencer::idx_Columns), ctx)) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqpCnSequencer::idx_DefaultConstraintColumns), ctx)) {
        return TStatus::Error;
    }

    auto inputNodeTypeNode = node->Child(TKqpCnSequencer::idx_InputItemType);
    if (!EnsureType(*inputNodeTypeNode, ctx)) {
        return TStatus::Error;
    }

    TCoAtomList columns{node->ChildPtr(TKqpCnSequencer::idx_Columns)};
    auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, columns, withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));
    return TStatus::Ok;
}

TStatus AnnotateStreamLookupConnection(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns) {

    if (!EnsureArgsCount(*node, 5, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureCallable(*node->Child(TKqpCnStreamLookup::idx_Output), ctx)) {
        return TStatus::Error;
    }

    if (!TDqOutput::Match(node->Child(TKqpCnStreamLookup::idx_Output))) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnStreamLookup::idx_Output)->Pos()),
            TStringBuilder() << "Expected " << TDqOutput::CallableName()));
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqpCnStreamLookup::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqpCnStreamLookup::idx_Columns), ctx)) {
        return TStatus::Error;
    }

    TCoAtomList columns{node->ChildPtr(TKqpCnStreamLookup::idx_Columns)};
    auto inputTypeNode = node->Child(TKqpCnStreamLookup::idx_InputType);

    if (!EnsureType(*inputTypeNode, ctx)) {
        return TStatus::Error;
    }

    auto inputType = inputTypeNode->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
    const TTypeAnnotationNode* inputItemType;
    if (!EnsureNewSeqType<false>(node->Pos(), *inputType, ctx, &inputItemType)) {
        return TStatus::Error;
    }

    YQL_ENSURE(inputItemType);

    TCoNameValueTupleList settingsNode{node->ChildPtr(TKqpCnStreamLookup::idx_Settings)};
    auto settings = TKqpStreamLookupSettings::Parse(settingsNode);

    if (settings.Strategy == EStreamLookupStrategyType::LockAndLookupRows) {
        if (!EnsureStructType(node->Pos(), *inputItemType, ctx)) {
            return TStatus::Error;
        }

        auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, columns, withSystemColumns);
        if (!rowType) {
            return TStatus::Error;
        }

        node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));
    } else if (settings.Strategy == EStreamLookupStrategyType::LookupRows
        || settings.Strategy == EStreamLookupStrategyType::LookupUniqueRows) {

        if (!EnsureStructType(node->Pos(), *inputItemType, ctx)) {
            return TStatus::Error;
        }

        const auto& lookupKeyColumns = inputItemType->Cast<TStructExprType>()->GetItems();
        for (const auto& keyColumn : lookupKeyColumns) {
            if (!table.second->GetKeyColumnIndex(TString(keyColumn->GetName()))) {
                return TStatus::Error;
            }
        }

        auto rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, columns, withSystemColumns);
        if (!rowType) {
            return TStatus::Error;
        }

        node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));

    } else if (settings.Strategy == EStreamLookupStrategyType::LookupJoinRows
        || settings.Strategy == EStreamLookupStrategyType::LookupSemiJoinRows) {

        if (!EnsureTupleType(node->Pos(), *inputItemType, ctx)) {
            return TStatus::Error;
        }

        auto inputTupleType = inputItemType->Cast<TTupleExprType>();
        if (inputTupleType->GetSize() < 2 || inputTupleType->GetSize() > 3) {
            ctx.AddError(
                TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Table stream lookup has unexpected input tuple, expected tuple size 2 or 3, but found %s"
                    << inputTupleType->GetSize()));
            return TStatus::Error;
        }

        if (!EnsureOptionalType(node->Pos(), *inputTupleType->GetItems()[1], ctx)) {
            return TStatus::Error;
        }

        auto joinKeyType = inputTupleType->GetItems()[1]->Cast<TOptionalExprType>()->GetItemType();
        if (!EnsureStructType(node->Pos(), *joinKeyType, ctx)) {
            return TStatus::Error;
        }

        if (!EnsureStructType(node->Pos(), *inputTupleType->GetItems()[0], ctx)) {
            return TStatus::Error;
        }

        const TStructExprType* joinKeys = joinKeyType->Cast<TStructExprType>();
        const TStructExprType* leftRowType = inputTupleType->GetItems()[0]->Cast<TStructExprType>();

        for (const auto& inputKey : joinKeys->GetItems()) {
            if (!table.second->GetKeyColumnIndex(TString(inputKey->GetName()))) {
                return TStatus::Error;
            }
        }

        auto rightRowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, columns, withSystemColumns);
        if (!rightRowType) {
            return TStatus::Error;
        }

        TVector<const TTypeAnnotationNode*> outputTypes;
        outputTypes.push_back(leftRowType);
        outputTypes.push_back(ctx.MakeType<TOptionalExprType>(rightRowType));
        outputTypes.push_back(ctx.MakeType<TDataExprType>(EDataSlot::Uint64));

        auto outputItemType = ctx.MakeType<TTupleExprType>(outputTypes);
        node->SetTypeAnn(ctx.MakeType<TStreamExprType>(outputItemType));

    } else {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnStreamLookup::idx_Settings)->Pos()),
            TStringBuilder() << "Unexpected lookup strategy: " << settings.Strategy));
        return TStatus::Error;
    }

    return TStatus::Ok;
}

TStatus AnnotateVectorResolveConnection(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData) {

    if (!EnsureArgsCount(*node, 5, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureCallable(*node->Child(TKqpCnVectorResolve::idx_Output), ctx)) {
        return TStatus::Error;
    }

    if (!TDqOutput::Match(node->Child(TKqpCnVectorResolve::idx_Output))) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnVectorResolve::idx_Output)->Pos()),
            TStringBuilder() << "Expected " << TDqOutput::CallableName()));
        return TStatus::Error;
    }

    // Check table
    auto table = ResolveTable(node->Child(TKqpCnVectorResolve::idx_Table), ctx, cluster, tablesData);
    auto tableDesc = table.second;
    if (!tableDesc) {
        return TStatus::Error;
    }

    YQL_ENSURE(tableDesc->Metadata, "Expected loaded metadata");

    auto indexName = node->Child(TKqpCnVectorResolve::idx_Index)->Content();
    TIndexDescription *indexDesc = nullptr;
    for (auto& index: tableDesc->Metadata->Indexes) {
        if (index.Name == indexName) {
            indexDesc = &index;
        }
    }
    if (!indexDesc) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnVectorResolve::idx_Index)->Pos()),
            TStringBuilder() << "Index does not exist"));
        return TStatus::Error;
    }
    if (!TIndexDescription::IsVectorIndex(indexDesc->Type)) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnVectorResolve::idx_Index)->Pos()),
            TStringBuilder() << "Index is not a vector index"));
        return TStatus::Error;
    }

    // Check transform input type
    auto inputTypeNode = node->Child(TKqpCnVectorResolve::idx_InputType);
    if (!EnsureType(*inputTypeNode, ctx)) {
        return TStatus::Error;
    }

    auto inputType = inputTypeNode->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
    const TTypeAnnotationNode* inputItemType;
    if (!EnsureNewSeqType<false>(node->Pos(), *inputType, ctx, &inputItemType)) {
        return TStatus::Error;
    }

    YQL_ENSURE(inputItemType);

    if (!EnsureStructType(node->Pos(), *inputItemType, ctx)) {
        return TStatus::Error;
    }

    const auto& inputColumns = inputItemType->Cast<TStructExprType>()->GetItems();
    TSet<TString> inputColSet;
    for (const auto& keyColumn : inputColumns) {
        inputColSet.insert(TString(keyColumn->GetName()));
    }

    // Input must contain PK columns and index key columns
    // Index data columns may also be requested but they're not required
    for (const auto& keyColumn : tableDesc->Metadata->KeyColumnNames) {
        if (!inputColSet.contains(keyColumn)) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnVectorResolve::idx_InputType)->Pos()),
                TStringBuilder() << "Input must contain all table PK columns"));
            return TStatus::Error;
        }
    }
    if (!inputColSet.contains(indexDesc->KeyColumns.back())) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnVectorResolve::idx_InputType)->Pos()),
            TStringBuilder() << "Input must contain the embedding column: " << indexDesc->KeyColumns.back()));
        return TStatus::Error;
    }

    // Generate output type
    TVector<const TItemExprType*> rowItems;
    TSet<TString> outputColSet;

    // First cluster ID
    rowItems.push_back(ctx.MakeType<TItemExprType>(NTableIndex::NKMeans::ParentColumn, ctx.MakeType<TDataExprType>(EDataSlot::Uint64)));

    // Then primary key columns
    for (const auto& keyColumn : tableDesc->Metadata->KeyColumnNames) {
        auto type = tableDesc->GetColumnType(keyColumn);
        YQL_ENSURE(type, "No key column: " << keyColumn);

        auto itemType = ctx.MakeType<TItemExprType>(keyColumn, type);
        if (!itemType->Validate(node->Pos(), ctx)) {
            return TStatus::Error;
        }
        rowItems.push_back(itemType);
        outputColSet.insert(keyColumn);
    }

    if (node->Child(TKqpCnVectorResolve::idx_WithData)->Content() == "true") {
        const auto& embeddingColumn = indexDesc->KeyColumns.back();
        if (indexDesc->Type == TIndexDescription::EType::GlobalSyncHnsw
                && !outputColSet.contains(embeddingColumn)) {
            auto type = tableDesc->GetColumnType(embeddingColumn);
            YQL_ENSURE(type, "No embedding column: " << embeddingColumn);
            auto itemType = ctx.MakeType<TItemExprType>(embeddingColumn, type);
            if (!itemType->Validate(node->Pos(), ctx)) {
                return TStatus::Error;
            }
            rowItems.push_back(itemType);
            outputColSet.insert(embeddingColumn);
        }

        // Then index data columns which are not also part of the PK
        for (const auto& dataColumn : indexDesc->DataColumns) {
            YQL_ENSURE(inputColSet.contains(dataColumn), "No data column in input: " << dataColumn);
            if (outputColSet.contains(dataColumn)) {
                continue;
            }
            auto type = tableDesc->GetColumnType(dataColumn);
            YQL_ENSURE(type, "No data column: " << dataColumn);

            auto itemType = ctx.MakeType<TItemExprType>(dataColumn, type);
            if (!itemType->Validate(node->Pos(), ctx)) {
                return TStatus::Error;
            }
            rowItems.push_back(itemType);
            outputColSet.insert(dataColumn);
        }
    }

    auto rowType = ctx.MakeType<TStructExprType>(rowItems);
    if (!rowType->Validate(node->Pos(), ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));

    return TStatus::Ok;
}

const TTypeAnnotationNode* GetVectorSearchRowType(TExprContext& ctx, const TKikimrTablesData& tablesData,
    const TString& cluster, const TString& table, TCoAtomList columns, TMaybeNode<TCoAtom> scoreColumn, bool withSystemColumns)
{
    if (!scoreColumn.IsValid()) {
        return GetReadTableRowType(ctx, tablesData, cluster, table, columns, withSystemColumns);
    }
    TVector<TCoAtom> realColumns;
    bool hasScore = false;
    for (const auto& column : columns) {
        if (column.Value() == scoreColumn.Cast().Value()) {
            hasScore = true;
        } else {
            realColumns.push_back(column);
        }
    }
    const auto real = Build<TCoAtomList>(ctx, columns.Pos()).Add(realColumns).Done();
    const auto* row = GetReadTableRowType(ctx, tablesData, cluster, table, real, withSystemColumns);
    if (!row) {
        return nullptr;
    }
    TVector<const TItemExprType*> items(row->Cast<TStructExprType>()->GetItems().begin(), row->Cast<TStructExprType>()->GetItems().end());
    if (hasScore) {
        items.push_back(ctx.MakeType<TItemExprType>(TString(scoreColumn.Cast().Value()),
            ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(NUdf::EDataSlot::Float))));
    }
    return ctx.MakeType<TStructExprType>(items);
}

// Logical node TKqlReadTableVectorIndex: reads the top-K rows of the main table
// nearest to the target vector. Output type is a list of the requested main-table columns.
TStatus AnnotateReadTableVectorIndex(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    // PrefixRows (the per-prefix-group root cluster rows) is an optional last child.
    if (!EnsureMinMaxArgsCount(*node, 5, 7, ctx)) {
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqlReadTableVectorIndex::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqlReadTableVectorIndex::idx_Index), ctx)) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqlReadTableVectorIndex::idx_Columns), ctx)) {
        return TStatus::Error;
    }
    TCoAtomList columns{node->ChildPtr(TKqlReadTableVectorIndex::idx_Columns)};

    if (node->ChildrenSize() > TKqlReadTableVectorIndex::idx_PrefixRows
            && !TCoVoid::Match(node->Child(TKqlReadTableVectorIndex::idx_PrefixRows))) {
        // Prefixed index: the prefix-table rows carry the root __ydb_parent id per group.
        const TTypeAnnotationNode* prefixType = node->Child(TKqlReadTableVectorIndex::idx_PrefixRows)->GetTypeAnn();
        const TTypeAnnotationNode* prefixItemType = nullptr;
        if (!EnsureNewSeqType<false>(node->Child(TKqlReadTableVectorIndex::idx_PrefixRows)->Pos(), *prefixType, ctx, &prefixItemType)) {
            return TStatus::Error;
        }
        if (!EnsureStructType(node->Child(TKqlReadTableVectorIndex::idx_PrefixRows)->Pos(), *prefixItemType, ctx)) {
            return TStatus::Error;
        }
        const auto* prefixStruct = prefixItemType->Cast<TStructExprType>();
        if (!prefixStruct->FindItem(NTableIndex::NKMeans::ParentColumn)) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder()
                << "TKqlReadTableVectorIndex: PrefixRows must contain the "
                << NTableIndex::NKMeans::ParentColumn << " column"));
            return TStatus::Error;
        }
    }

    auto rowType = GetVectorSearchRowType(ctx, tablesData, cluster, table.first, columns, TKqlReadTableVectorIndex{node}.ScoreColumn(), withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TListExprType>(rowType));

    return TStatus::Ok;
}

// Physical input-transform connection TKqpCnVectorSearch: same output as the
// logical node but as a stream (it feeds a compute stage).
TStatus AnnotateVectorSearchConnection(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{
    // HasPrefix is an optional last child (prefixed index).
    if (!EnsureMinMaxArgsCount(*node, 6, 8, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureCallable(*node->Child(TKqpCnVectorSearch::idx_Output), ctx)) {
        return TStatus::Error;
    }
    if (!TDqOutput::Match(node->Child(TKqpCnVectorSearch::idx_Output))) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Child(TKqpCnVectorSearch::idx_Output)->Pos()),
            TStringBuilder() << "Expected " << TDqOutput::CallableName()));
        return TStatus::Error;
    }

    auto table = ResolveTable(node->Child(TKqpCnVectorSearch::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    if (!EnsureType(*node->Child(TKqpCnVectorSearch::idx_InputType), ctx)) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqpCnVectorSearch::idx_Index), ctx)) {
        return TStatus::Error;
    }

    if (!EnsureTupleOfAtoms(*node->Child(TKqpCnVectorSearch::idx_Columns), ctx)) {
        return TStatus::Error;
    }
    TCoAtomList columns{node->ChildPtr(TKqpCnVectorSearch::idx_Columns)};

    auto rowType = GetVectorSearchRowType(ctx, tablesData, cluster, table.first, columns, TKqpCnVectorSearch{node}.ScoreColumn(), withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TStreamExprType>(rowType));

    return TStatus::Ok;
}

TStatus AnnotateIndexLookupJoin(const TExprNode::TPtr& node, TExprContext& ctx) {

    if (!EnsureArgsCount(*node, 4, ctx)) {
        return TStatus::Error;
    }

    auto inputType = node->Child(TKqlIndexLookupJoinBase::idx_Input)->GetTypeAnn();
    const TTypeAnnotationNode* inputItemType;
    if (!EnsureNewSeqType<false>(node->Pos(), *inputType, ctx, &inputItemType)) {
        return TStatus::Error;
    }

    YQL_ENSURE(inputItemType);
    if (!EnsureTupleType(node->Pos(), *inputItemType, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureTupleTypeSize(node->Pos(), inputItemType, 3, ctx)) {
        return TStatus::Error;
    }

    auto inputTupleType = inputItemType->Cast<TTupleExprType>();
    if (!EnsureStructType(node->Pos(), *inputTupleType->GetItems()[0], ctx)) {
        return TStatus::Error;
    }

    const TStructExprType* leftRowType = inputTupleType->GetItems()[0]->Cast<TStructExprType>();

    if (!EnsureOptionalType(node->Pos(), *inputTupleType->GetItems()[1], ctx)) {
        return TStatus::Error;
    }

    auto rightRowType = inputTupleType->GetItems()[1]->Cast<TOptionalExprType>()->GetItemType();
    if (!EnsureStructType(node->Pos(), *rightRowType, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqlIndexLookupJoinBase::idx_JoinType), ctx)) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqlIndexLookupJoinBase::idx_LeftLabel), ctx)) {
        return TStatus::Error;
    }

    TCoAtom leftLabel(node->Child(TKqlIndexLookupJoinBase::idx_LeftLabel));

    if (!EnsureAtom(*node->Child(TKqlIndexLookupJoinBase::idx_RightLabel), ctx)) {
        return TStatus::Error;
    }

    TCoAtom rightLabel(node->Child(TKqlIndexLookupJoinBase::idx_RightLabel));
    TCoAtom joinType(node->Child(TKqlIndexLookupJoinBase::idx_JoinType));

    TVector<const TItemExprType*> resultStructItems;
    for (const auto& item : leftRowType->GetItems()) {
        TString itemName = leftLabel.Value().empty()
            ? TString(item->GetName())
            : TString::Join(leftLabel.Value(), ".", item->GetName());
        resultStructItems.emplace_back(ctx.MakeType<TItemExprType>(itemName, item->GetItemType()));
    }

    if (RightJoinSideAllowed(joinType.Value())) {
        for (const auto& item : rightRowType->Cast<TStructExprType>()->GetItems()) {
            const bool makeOptional = RightJoinSideOptional(joinType.Value()) && !item->GetItemType()->IsOptionalOrNull();

            const TTypeAnnotationNode* itemType = makeOptional
                ? ctx.MakeType<TOptionalExprType>(item->GetItemType())
                : item->GetItemType();

            TString itemName = rightLabel.Value().empty()
                ? TString(item->GetName())
                : TString::Join(rightLabel.Value(), ".", item->GetName());
            resultStructItems.emplace_back(ctx.MakeType<TItemExprType>(itemName, itemType));
        }
    }

    auto outputRowType = ctx.MakeType<TStructExprType>(resultStructItems);
    const bool isPhysical = TKqpIndexLookupJoin::Match(node.Get());
    if (isPhysical) {
        node->SetTypeAnn(ctx.MakeType<TStreamExprType>(outputRowType));
    } else {
        node->SetTypeAnn(ctx.MakeType<TListExprType>(outputRowType));
    }

    return TStatus::Ok;
}

TStatus AnnotateUnsafeTruncate(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 1, ctx)) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqlUnsafeTruncate::idx_TablePath), ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(ctx.MakeType<TListExprType>(MakeKqpEffectType(ctx)));
    return TStatus::Ok;
}

TStatus AnnotateTableTruncateSettings(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 1, ctx)
        || !EnsureAtom(*node->Child(TKqpTableTruncateSettings::idx_TablePath), ctx)) {
        return TStatus::Error;
    }
    node->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    return TStatus::Ok;
}

TStatus AnnotateExternalEffect(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 1, ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(node->Child(TKqlExternalEffect::idx_Input)->GetTypeAnn());
    return TStatus::Ok;
}

TStatus AnnotateKqpSinkEffect(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return TStatus::Error;
    }

    if (!TDqStageBase::Match(node->Child(TKqpSinkEffect::idx_Stage))) {
        return TStatus::Error;
    }

    if (!EnsureAtom(*node->Child(TKqpSinkEffect::idx_SinkIndex), ctx)) {
        return TStatus::Error;
    }

    node->SetTypeAnn(node->Child(TKqpSinkEffect::idx_Stage)->GetTypeAnn());
    return TStatus::Ok;
}

TStatus AnnotateTableSinkSettings(const TExprNode::TPtr& input, TExprContext& ctx) {
    if (!EnsureMinMaxArgsCount(*input, 9, 10, ctx)) {
        return TStatus::Error;
    }
    input->SetTypeAnn(ctx.MakeType<TVoidExprType>());
    return TStatus::Ok;
}

TStatus AnnotateSublinkBase(const TExprNode::TPtr& node, TExprContext& ctx) {
    auto subquery = node->Child(TKqpSublinkBase::idx_Subquery);
    auto itemType = subquery->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    auto valueType = itemType->GetItems()[0]->GetItemType();

    if (TKqpExprSublink::Match(node.Get())) {
        if (!valueType->IsOptionalOrNull()) {
            valueType = ctx.MakeType<TOptionalExprType>(valueType);
        }
        node->SetTypeAnn(valueType);
        return TStatus::Ok;
    }

    YQL_CLOG(TRACE, CoreDq) << "Checking boolean sublink";


    if (TKqpInSublink::Match(node.Get())) {
        auto& lambda = node->ChildRef(TKqpInSublink::idx_InLambda);
        auto outerTypeNode = node->Child(TKqpInSublink::idx_OuterType);
        auto outerType = outerTypeNode->GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
      
        
        TVector<const TItemExprType*> newItemTypes;
        // Need to modify the outer type to remove _alias prefix
        for (auto itemType : outerType->GetItems()) {
            auto oldTypeName = TString(itemType->GetName());
            if (oldTypeName.StartsWith("_alias_")) {
                auto newTypeName = oldTypeName.substr(7);
                newItemTypes.push_back(ctx.MakeType<TItemExprType>(newTypeName, itemType->GetItemType()));
            }
            newItemTypes.push_back(ctx.MakeType<TItemExprType>(oldTypeName, itemType->GetItemType()));
        }
        auto fixedOuterType = ctx.MakeType<TStructExprType>(newItemTypes);

        YQL_CLOG(TRACE, CoreDq) << "Outer type: " << *(TTypeAnnotationNode*)fixedOuterType;

        if (!UpdateLambdaAllArgumentsTypes(lambda, { fixedOuterType, valueType }, ctx)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (!lambda->GetTypeAnn()) {
            return IGraphTransformer::TStatus::Repeat;
        }

        // Keep the type the frontend gave the YqlSubLink (SqlSubLinkWrapper): Bool? for a nullable lookup, and with
        // ANSI IN also for nullable collection items.
        const auto lookupType = lambda->Tail().Head().GetTypeAnn();
        Y_ENSURE(lookupType, "Missing IN lookup type");
        bool optionalResult = lookupType->HasOptionalOrNull();
        const auto settings = TKqpInSublink(node).Settings();
        if (settings.IsValid()) {
            optionalResult |= HasSetting(settings.Cast().Ref(), "ansiIn") && IsSqlInCollectionItemsNullable(lookupType, valueType);
        }
        if (optionalResult) {
            node->SetTypeAnn(ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(EDataSlot::Bool)));
            return TStatus::Ok;
        }
    }

    node->SetTypeAnn(ctx.MakeType<TDataExprType>(EDataSlot::Bool));

    return TStatus::Ok;
}

TStatus AnnotateInfuseDependents(const TExprNode::TPtr& node, TExprContext& ctx) {
    auto input = node->Child(TKqpInfuseDependents::idx_Input);
    auto itemType = input->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    TVector<const TItemExprType*> structItemTypes = itemType->GetItems();

    auto columns = node->Child(TKqpInfuseDependents::idx_Columns);
    auto types = node->Child(TKqpInfuseDependents::idx_Types);

    for (size_t i=0; i<columns->ChildrenSize(); i++) {
        auto columnType = types->Child(i)->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
        auto correlatedType = ctx.MakeType<TItemExprType>(columns->Child(i)->Content(), columnType);
        structItemTypes.push_back(correlatedType);
    }

    auto newStructType = ctx.MakeType<TStructExprType>(structItemTypes);
    node->SetTypeAnn(ctx.MakeType<TListExprType>(newStructType));

    return TStatus::Ok;
}

TStatus AnnotateOpRead(const TExprNode::TPtr& node, TExprContext& ctx, const TString& cluster,
    const TKikimrTablesData& tablesData, bool withSystemColumns)
{

    auto table = ResolveTable(node->Child(TKqpOpRead::idx_Table), ctx, cluster, tablesData);
    if (!table.second) {
        return TStatus::Error;
    }

    YQL_ENSURE(table.second->Metadata, "Expected loaded metadata");

    auto meta = table.second->Metadata;

    auto alias = node->Child(TKqpOpRead::idx_Alias);

    const auto& columns = node->ChildPtr(TKqpOpRead::idx_Columns);
    if (!EnsureTupleOfAtoms(*columns, ctx)) {
        return TStatus::Error;
    }

    const TTypeAnnotationNode* rowType = GetReadTableRowType(ctx, tablesData, cluster, table.first, TCoAtomList(columns), withSystemColumns);
    if (!rowType) {
        return TStatus::Error;
    }

    TVector<const TItemExprType*> structItemTypes = rowType->Cast<TStructExprType>()->GetItems();
    TVector<const TItemExprType*> newItemTypes;
    for (const auto *t : structItemTypes) {
        TString aliasName = TString(alias->Content());
        TString columnName = TString(t->GetName());
        TString fullName = aliasName != "" ? aliasName + "." + columnName : columnName;
        newItemTypes.push_back(ctx.MakeType<TItemExprType>(fullName, t->GetItemType()));
    }

    YQL_CLOG(TRACE, CoreDq) << "Row type:" << *rowType;

    auto newStructType = ctx.MakeType<TStructExprType>(newItemTypes);
    node->SetTypeAnn(ctx.MakeType<TListExprType>(newStructType));

    return TStatus::Ok;
}

TStatus AnnotateOpEmptySource(const TExprNode::TPtr& input, TExprContext& ctx) {
    if (input->ChildrenSize()) {
        const auto sourceType = input->ChildPtr(0)->GetTypeAnn();
        Y_ENSURE(sourceType && sourceType->GetKind() == ETypeAnnotationKind::List, "Invalid type for EmptySource input, expected List");
        Y_ENSURE(sourceType->Cast<TListExprType>()->GetItemType()->GetKind() == ETypeAnnotationKind::Struct, "Invalid type Empty source input, expected Struct");
        input->SetTypeAnn(sourceType);
        return TStatus::Ok;
    }

    TVector<const TItemExprType*> resultItems;
    auto resultType = ctx.MakeType<TStructExprType>(resultItems);
    input->SetTypeAnn(ctx.MakeType<TListExprType>(resultType));
    return TStatus::Ok;
}

TStatus AnnotateOpMapElementLambda(const TExprNode::TPtr& input, TExprContext& ctx) {
    auto mapElementLambda = TKqpOpMapElementLambda(input);
    const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpMapElementLambda::idx_Input)->GetTypeAnn();
    const TTypeAnnotationNode* itemType = inputType->Cast<TListExprType>()->GetItemType();
    auto& lambda = input->ChildRef(TKqpOpMapElementLambda::idx_Lambda);
    if (!UpdateLambdaAllArgumentsTypes(lambda, {itemType}, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto lambdaType = lambda->GetTypeAnn();
    if (!lambdaType) {
        return IGraphTransformer::TStatus::Repeat;
    }

    if (mapElementLambda.ForceOptional().StringValue() == "True" && !lambdaType->IsOptionalOrNull()) {
        lambdaType = ctx.MakeType<TOptionalExprType>(lambdaType);
    }

    auto variable = input->ChildRef(TKqpOpMapElementLambda::idx_Variable);
    auto res = ctx.MakeType<TItemExprType>(variable->Content(), lambdaType);

    input->SetTypeAnn(res);
    return TStatus::Ok;
}

TStatus AnnotateOpMapElementRename(const TExprNode::TPtr& input, TExprContext& ctx) {
    Y_UNUSED(ctx);

    const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpMapElementLambda::idx_Input)->GetTypeAnn();
    auto structType = inputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    auto typeItems = structType->GetItems();

    auto from = input->ChildRef(TKqpOpMapElementRename::idx_From);
    auto typeIt = std::find_if(typeItems.begin(), typeItems.end(), [&from](const TItemExprType* t){
        return from->Content() == t->GetName();
    });

    if (typeIt==typeItems.end()) {
        YQL_CLOG(TRACE, CoreDq) << "Trying to find " << from->Content() << " in " << *(TTypeAnnotationNode*)structType;
    }

    Y_ENSURE(typeIt!=typeItems.end());

    auto variable = input->ChildRef(TKqpOpMapElementRename::idx_Variable);
    auto res = ctx.MakeType<TItemExprType>(variable->Content(), (*typeIt)->GetItemType());

    input->SetTypeAnn(res);
    return TStatus::Ok;
}

TStatus AnnotateOpMap(const TExprNode::TPtr& input, TExprContext& ctx) {
    TVector<const TItemExprType*> structItemTypes;

    if (input->ChildrenSize() <= TKqpOpMap::idx_Project) {
        const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpMap::idx_Input)->GetTypeAnn();
        auto structType = inputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();

        for (auto t : structType->GetItems()) {
            structItemTypes.push_back(t);
        }
    }

    for (size_t idx = 0; idx < input->ChildPtr(TKqpOpMap::idx_MapElements)->ChildrenSize(); idx++) {
        auto& element = input->ChildPtr(TKqpOpMap::idx_MapElements)->ChildRef(idx);
        auto type = (const TTypeAnnotationNode*)element->GetTypeAnn();
        structItemTypes.push_back((const TItemExprType*)type);
    }

    auto resultItemType = ctx.MakeType<TStructExprType>(structItemTypes);
    const TTypeAnnotationNode* resultAnn = ctx.MakeType<TListExprType>(resultItemType);

    input->SetTypeAnn(resultAnn);

    YQL_CLOG(TRACE, CoreDq) << "Type annotation for OpMap done: " << *resultAnn;

    return TStatus::Ok;
}

TStatus AnnotateOpProject(const TExprNode::TPtr& input, TExprContext& ctx) {
    auto structType = input->ChildPtr(TKqpOpProject::idx_Input)->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    TVector<const TItemExprType*> structItemTypes;
    auto typeItems = structType->GetItems();

    for (size_t i=0; i<input->ChildPtr(TKqpOpProject::idx_ProjectList)->ChildrenSize(); i++) {
        auto proj = input->ChildPtr(TKqpOpProject::idx_ProjectList)->ChildRef(i);
        auto typeItemIt = std::find_if(typeItems.begin(), typeItems.end(), [&proj](const TItemExprType* t){
            return proj->Content() == t->GetName();
        });
        if (typeItemIt == typeItems.end()) {
            continue;
        }

        structItemTypes.push_back(*typeItemIt);
    }

    auto resultItemType = ctx.MakeType<TStructExprType>(structItemTypes);
    const TTypeAnnotationNode* resultAnn = ctx.MakeType<TListExprType>(resultItemType);

    input->SetTypeAnn(resultAnn);

    YQL_CLOG(TRACE, CoreDq) << "Type annotation for OpProject done: " << *resultAnn;

    return TStatus::Ok;
}

TStatus AnnotateOpReplaceAlias(const TExprNode::TPtr& input, TExprContext& ctx) {
    auto structType = input->ChildPtr(TKqpOpReplaceAlias::idx_Input)->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    TVector<const TItemExprType*> structItemTypes;
    auto typeItems = structType->GetItems();

    for (const auto& item: typeItems) {
        auto columnName = TString(item->GetName());
        if (auto it = columnName.find("."); it != TString::npos) {
            columnName = columnName.substr(it+1);
        }

        auto alias = TString(input->ChildPtr(TKqpOpReplaceAlias::idx_Alias)->Content());
        columnName = alias + "." + columnName;
        structItemTypes.push_back(ctx.MakeType<TItemExprType>(columnName, item->GetItemType()));
    }

    auto resultItemType = ctx.MakeType<TStructExprType>(structItemTypes);
    const TTypeAnnotationNode* resultAnn = ctx.MakeType<TListExprType>(resultItemType);
    input->SetTypeAnn(resultAnn);
    return TStatus::Ok;
}

// RewriteSelect records SELECT order in the final projecting Map. Follow only
// its output wrappers; the struct type has canonical name order instead.
TString GetSelectColumn(const TExprNode::TPtr& input, size_t index) {
    if (auto map = TMaybeNode<TKqpOpMap>(input)) {
        Y_ENSURE(map.Cast().Project(), "Expected SELECT projection");
        return map.Cast().MapElements().Item(index).Variable().StringValue();
    }
    if (auto alias = TMaybeNode<TKqpOpReplaceAlias>(input)) {
        const auto name = GetSelectColumn(alias.Cast().Input().Ptr(), index);
        const auto dot = name.find('.');
        return alias.Cast().Alias().StringValue() + "." + name.substr(dot == TString::npos ? 0 : dot + 1);
    }
    Y_ENSURE(TKqpOpLimit::Match(input.Get()) || TKqpOpSort::Match(input.Get()) || TKqpOpSetOp::Match(input.Get()),
        "Expected SELECT projection, got " << input->Content());
    return GetSelectColumn(input->HeadPtr(), index);
}

TStatus AnnotateOpReplaceColumns(const TExprNode::TPtr& input, TExprContext& ctx) {
    auto structType = input->ChildPtr(TKqpOpReplaceColumns::idx_Input)->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    TVector<const TItemExprType*> structItemTypes;
    auto typeItems = structType->GetItems();
    auto columns = input->ChildPtr(TKqpOpReplaceColumns::idx_Columns);
    Y_ENSURE(typeItems.size() == columns->ChildrenSize());

    for (size_t i = 0; i < typeItems.size(); i++) {
        const auto name = GetSelectColumn(input->ChildPtr(TKqpOpReplaceColumns::idx_Input), i);
        const auto* type = structType->FindItemType(name);
        Y_ENSURE(type, "Unknown projection column " << name);
        auto newName = columns->ChildPtr(i)->Content();
        structItemTypes.push_back(ctx.MakeType<TItemExprType>(newName, type));
    }

    auto resultItemType = ctx.MakeType<TStructExprType>(structItemTypes);
    const TTypeAnnotationNode* resultAnn = ctx.MakeType<TListExprType>(resultItemType);
    input->SetTypeAnn(resultAnn);
    return TStatus::Ok;    
}

TStatus AnnotateOpFilter(const TExprNode::TPtr& input, TExprContext& ctx) {

    const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpFilter::idx_Input)->GetTypeAnn();
    YQL_CLOG(TRACE, CoreDq) << "Type annotation for OpFilter, inputType: " << *inputType;

    auto itemType = inputType->Cast<TListExprType>()->GetItemType();

    auto& lambda = input->ChildRef(TKqpOpFilter::idx_Lambda);

    if (!UpdateLambdaAllArgumentsTypes(lambda, {itemType}, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto lambdaType = lambda->GetTypeAnn();
    if (!lambdaType) {
        return IGraphTransformer::TStatus::Repeat;
    }

    //if(!EnsureSpecificDataType(*lambda, EDataSlot::Bool, ctx, false)) {
    //    return IGraphTransformer::TStatus::Error;
    //}

    input->SetTypeAnn(inputType);

    return TStatus::Ok;
}

bool IsSupportedJoinKind(const TString &joinKind) {
    return joinKind == "Left" || joinKind == "LeftSemi" || joinKind == "LeftOnly" || 
        joinKind == "Right" || joinKind == "RightSemi" || joinKind == "RightOnly" || 
        joinKind == "Inner" || joinKind == "Cross" || joinKind == "Full";
}

const TStructExprType* JoinResultType(const TTypeAnnotationNode* leftType, const TTypeAnnotationNode* rightType, TString joinKind, TExprContext& ctx) {
    auto leftItemType = leftType->Cast<TListExprType>()->GetItemType();
    auto rightItemType = rightType->Cast<TListExprType>()->GetItemType();

    const bool columnsNeedOptional = (joinKind == "Left" || joinKind == "Right" || joinKind == "Full");
    const bool rightJoin = (joinKind == "Right" || joinKind == "RightSemi" || joinKind == "RightOnly");
    const bool semiOrOnlyJoin = (joinKind == "LeftSemi" || joinKind == "LeftOnly" || joinKind == "RightSemi" || joinKind == "RightOnly");
    const bool isFullJoin = (joinKind == "Full");
    
    if (rightJoin) {
        std::swap(leftItemType, rightItemType);
    }

    TVector<const TItemExprType*> structItemTypes;
    
    for (const auto *item : leftItemType->Cast<TStructExprType>()->GetItems()){
        if (item->GetItemType()->IsOptionalOrNull() || !isFullJoin) {
            structItemTypes.push_back(item);
        } else {
            auto colName = item->GetName();
            const TTypeAnnotationNode* colType = item->GetItemType();
            structItemTypes.push_back(ctx.MakeType<TItemExprType>(colName, ctx.MakeType<TOptionalExprType>(colType)));
        }
    }

    if (!semiOrOnlyJoin) {
        for (const auto *item : rightItemType->Cast<TStructExprType>()->GetItems()) {
            if (item->GetItemType()->IsOptionalOrNull() || !columnsNeedOptional) {
                structItemTypes.push_back(item);
            } else {
                auto colName = item->GetName();
                const TTypeAnnotationNode* colType = item->GetItemType();
                structItemTypes.push_back(ctx.MakeType<TItemExprType>(colName, ctx.MakeType<TOptionalExprType>(colType)));
            }
        }
    }
    auto resultStructType = ctx.MakeType<TStructExprType>(structItemTypes);
    return resultStructType;
}

TStatus AnnotateOpJoinFilter(const TExprNode::TPtr& input, TExprContext& ctx) {
    auto leftInputType = input->ChildPtr(TKqpOpJoinFilter::idx_LeftInput)->GetTypeAnn();
    auto rightInputType = input->ChildPtr(TKqpOpJoinFilter::idx_RightInput)->GetTypeAnn();
    
    // Join filters operate on top of potenially joined tuples, so inner join is the right semantics
    auto itemType = JoinResultType(leftInputType, rightInputType, "Inner", ctx);

    auto& lambda = input->ChildRef(TKqpOpJoinFilter::idx_Lambda);

    if (!UpdateLambdaAllArgumentsTypes(lambda, {itemType}, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto lambdaType = lambda->GetTypeAnn();
    if (!lambdaType) {
        return IGraphTransformer::TStatus::Repeat;
    }

    input->SetTypeAnn(ctx.MakeType<TVoidExprType>());

    return TStatus::Ok;
}

TStatus AnnotateOpJoin(const TExprNode::TPtr& input, TExprContext& ctx) {
    auto leftInputType = input->ChildPtr(TKqpOpJoin::idx_LeftInput)->GetTypeAnn();
    auto rightInputType = input->ChildPtr(TKqpOpJoin::idx_RightInput)->GetTypeAnn();
    auto opJoin = TKqpOpJoin(input);
    const TString joinKind = TString(opJoin.JoinKind().StringValue());
    Y_ENSURE(IsSupportedJoinKind(joinKind), "Unsupported join kind");

    auto resultStructType = JoinResultType(leftInputType, rightInputType, joinKind, ctx);
    const TTypeAnnotationNode* resultAnn = ctx.MakeType<TListExprType>(resultStructType);
    input->SetTypeAnn(resultAnn);

    return TStatus::Ok;
}

TStatus AnnotateOpSetOp(const TExprNode::TPtr& input, TExprContext& ctx) {
    auto leftInputType = input->ChildPtr(TKqpOpSetOp::idx_LeftInput)->GetTypeAnn();
    auto rightInputType = input->ChildPtr(TKqpOpSetOp::idx_RightInput)->GetTypeAnn();
    auto leftStructType = leftInputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    auto rightStructType = rightInputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    auto leftItems = leftStructType->GetItems();
    auto rightItems = rightStructType->GetItems();
    Y_ENSURE(leftItems.size() == rightItems.size(), "Invalid number of fields for set operation.");

    const TTypeAnnotationNode* resultType;

    TString setOp = TString(input->ChildPtr(TKqpOpSetOp::idx_SetOp)->Content());

    if (setOp == "union" || setOp == "union_all") {
        TVector<const TItemExprType*> newItemTypes;
        for (ui32 i = 0, e = leftItems.size(); i < e; ++i) {
            if (leftItems[i]->GetItemType()->IsOptionalOrNull()) {
                newItemTypes.push_back(leftItems[i]);
            } else {
                newItemTypes.push_back(rightItems[i]);
            }
        }
        resultType = ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(newItemTypes));
    }
    else if (setOp == "intersect" || setOp == "intersect_all") {
        TVector<const TItemExprType*> newItemTypes;
        for (ui32 i = 0, e = leftItems.size(); i < e; ++i) {
            auto itemType = leftItems[i]->GetItemType();
            if (itemType->IsOptionalOrNull() && !rightItems[i]->GetItemType()->IsOptionalOrNull()) {
                auto nonOptType = ETypeAnnotationKind::Optional == itemType->GetKind() ? itemType->Cast<TOptionalExprType>()->GetItemType() : itemType;
                newItemTypes.push_back(ctx.MakeType<TItemExprType>(leftItems[i]->GetName(), nonOptType));
            } else {
                newItemTypes.push_back(leftItems[i]);
            }
        }
        resultType = ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(newItemTypes));
    } else if (setOp == "except" || setOp == "except_all") {
        resultType = leftInputType;
    } else {
        Y_ENSURE(false, TStringBuilder() << "Illegal set operator: " << setOp);
    }

    input->SetTypeAnn(resultType);

    return TStatus::Ok;
}

TStatus AnnotateOpLimit(const TExprNode::TPtr& input, TExprContext& ctx) {
    Y_UNUSED(ctx);
    const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpRoot::idx_Input)->GetTypeAnn();
    input->SetTypeAnn(inputType);
    return TStatus::Ok;
}

TStatus AnnotateOpSortElement(const TExprNode::TPtr& input, TExprContext& ctx) {
    const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpSortElement::idx_Input)->GetTypeAnn();
    const TTypeAnnotationNode* itemType = inputType->Cast<TListExprType>()->GetItemType();

    auto& lambda = input->ChildRef(TKqpOpSortElement::idx_Lambda);
    if (!UpdateLambdaAllArgumentsTypes(lambda, {itemType}, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto lambdaType = lambda->GetTypeAnn();
    if (!lambdaType) {
        return IGraphTransformer::TStatus::Repeat;
    }

    input->SetTypeAnn(lambdaType);
    return TStatus::Ok;
}

TStatus AnnotateOpSort(const TExprNode::TPtr& input, TExprContext& ctx) {
    Y_UNUSED(ctx);
    const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpSort::idx_Input)->GetTypeAnn();
    input->SetTypeAnn(inputType);
    return TStatus::Ok;
}

TStatus AnnotateOpAggregate(const TExprNode::TPtr& input, TExprContext& ctx) {
    const auto inputType = input->ChildPtr(TKqpOpAggregate::idx_Input)->GetTypeAnn();
    const auto* structType = inputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    auto opAggregate = TKqpOpAggregate(input);
    const bool scalarAggregation = opAggregate.KeyColumns().Empty();
    auto pos = input->Pos();

    TVector<const TItemExprType*> newItemTypes;
    THashMap<TString, const TTypeAnnotationNode*> aggTraitsMap;
    for (const auto* itemType : structType->GetItems()) {
        const auto itemName = itemType->GetName();
        aggTraitsMap.emplace(itemName, itemType->GetItemType());
    }

    for (const auto& keyColumn : opAggregate.KeyColumns()) {
        auto it = aggTraitsMap.find(TString(keyColumn));
        Y_ENSURE(it != aggTraitsMap.end());
        newItemTypes.push_back(ctx.MakeType<TItemExprType>(it->first, it->second));
    }

    for (const auto& traits : opAggregate.AggregationTraitsList()) {
        const auto originalColName = TString(traits.OriginalColName());
        const auto aggFunction = TString(traits.AggregationFunction());
        const auto resultColName = TString(traits.ResultColName());
        auto it = aggTraitsMap.find(originalColName);
        Y_ENSURE(it != aggTraitsMap.end());
        auto aggFieldType = it->second;

        if (aggFunction == "count") {
            aggFieldType = ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
        } else if (aggFunction == "sum") {
            Y_ENSURE(GetSumResultType(pos, *it->second, aggFieldType, ctx), "Unsupported type for sum aggregation function.");
        } else if (aggFunction == "avg") {
            Y_ENSURE(GetAvgResultType(pos, *it->second, aggFieldType, ctx), "Unsupported type for avg aggregation function.");
        } else if (aggFunction == "variance_1_1") {
            // I guess it's a same as avg.
            Y_ENSURE(GetAvgResultType(pos, *it->second, aggFieldType, ctx), "Unsupported type for variance aggregation function.");
        }

        // Special case for scalar aggregation (aka aggregation with empty keys).
        if (scalarAggregation && !aggFieldType->IsOptionalOrNull() &&
            (aggFunction == "min" || aggFunction == "max" || aggFunction == "sum" || aggFunction == "avg" || aggFunction == "variance_1_1" ||
             aggFunction == "some")) {
            aggFieldType = ctx.MakeType<TOptionalExprType>(aggFieldType);
        }

        newItemTypes.push_back(ctx.MakeType<TItemExprType>(resultColName, aggFieldType));
    }

    auto resultType = ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(newItemTypes));
    input->SetTypeAnn(resultType);
    return TStatus::Ok;
}

TStatus AnnotateOpGroupingSets(const TExprNode::TPtr& input, TExprContext& ctx) {
    const auto groupingSets = TKqpOpGroupingSets(input);
    const auto inputType = groupingSets.Input().Ptr()->GetTypeAnn();
    const auto* structType = inputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    const auto aggregate = groupingSets.Input();

    Y_ENSURE(!groupingSets.GroupingSets().Empty(), "Grouping sets list must not be empty");

    THashSet<TString> keysPresentInEverySet;
    bool first = true;
    bool hasEmptySet = false;
    for (const auto& groupingSet : groupingSets.GroupingSets()) {
        THashSet<TString> currentKeys;
        for (const auto& key : groupingSet) {
            currentKeys.insert(key.StringValue());
        }
        hasEmptySet = hasEmptySet || currentKeys.empty();

        if (first) {
            keysPresentInEverySet = std::move(currentKeys);
            first = false;
        } else {
            THashSet<TString> intersection;
            for (const auto& key : keysPresentInEverySet) {
                if (currentKeys.contains(key)) {
                    intersection.insert(key);
                }
            }
            keysPresentInEverySet = std::move(intersection);
        }
    }

    THashSet<TString> keyColumns;
    for (const auto& key : aggregate.KeyColumns()) {
        keyColumns.insert(key.StringValue());
    }

    THashSet<TString> scalarOptionalResults;
    if (hasEmptySet) {
        for (const auto& traits : aggregate.AggregationTraitsList()) {
            const auto function = traits.AggregationFunction().StringValue();
            // For empty keys column may become optional.
            if (function == "min" || function == "max" || function == "sum" || function == "avg" || function == "variance_1_1" || function == "some") {
                scalarOptionalResults.insert(traits.ResultColName().StringValue());
            }
        }
    }

    TVector<const TItemExprType*> resultItems;
    resultItems.reserve(structType->GetSize());
    for (const auto* item : structType->GetItems()) {
        const TString name(item->GetName());
        const auto* itemType = item->GetItemType();
        const bool nonCommonKey = keyColumns.contains(name) && !keysPresentInEverySet.contains(name);
        if ((nonCommonKey || scalarOptionalResults.contains(name)) && !itemType->IsOptionalOrNull()) {
            itemType = ctx.MakeType<TOptionalExprType>(itemType);
        }
        resultItems.push_back(ctx.MakeType<TItemExprType>(item->GetName(), itemType));
    }

    for (const auto& indicator : groupingSets.GroupingIndicators()) {
        Y_ENSURE(indicator.Size() == 2, "Grouping indicator must be a pair of a group by key and a column");
        const auto indicatorName = indicator.Item(1).StringValue();
        Y_ENSURE(!structType->FindItem(indicatorName), "Duplicate grouping indicator column " << indicatorName);
        resultItems.push_back(ctx.MakeType<TItemExprType>(indicatorName, ctx.MakeType<TDataExprType>(EDataSlot::Uint64)));
    }

    input->SetTypeAnn(ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(resultItems)));
    return TStatus::Ok;
}

TStatus AnnotateOpWindow(const TExprNode::TPtr& input, TExprContext& ctx) {
    const auto inputType = input->ChildPtr(TKqpOpWindow::idx_Input)->GetTypeAnn();
    const auto* structType = inputType->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    auto opWindow = TKqpOpWindow(input);
    auto pos = input->Pos();
    const bool frameNeverEmpty = WindowFrameFromNode(opWindow.Frame()).IsNeverEmpty();

    TVector<const TItemExprType*> newItemTypes(structType->GetItems().begin(), structType->GetItems().end());

    for (const auto& func : opWindow.WindowFuncs()) {
        const auto function = TString(func.Function());
        const auto resultColName = TString(func.ResultColName());
        const TTypeAnnotationNode* resultType = nullptr;

        if (TString(func.Kind()) == "Native") {
            resultType = ctx.MakeType<TDataExprType>(EDataSlot::Uint64);
        } else {
            Y_ENSURE(func.Arguments().Size() == 1, "Window aggregate expects a single argument");
            const auto* argType = structType->FindItemType(TString(func.Arguments().Item(0)));
            Y_ENSURE(argType, "Unknown window function argument");

            if (function == "count") {
                newItemTypes.push_back(ctx.MakeType<TItemExprType>(resultColName, ctx.MakeType<TDataExprType>(EDataSlot::Uint64)));
                continue;
            }
            if (function == "sum") {
                Y_ENSURE(GetSumResultType(pos, *argType, resultType, ctx), "Unsupported type for sum over a window.");
            } else if (function == "avg" || function == "variance_1_1") {
                Y_ENSURE(GetAvgResultType(pos, *argType, resultType, ctx), "Unsupported type for avg over a window.");
            } else {
                resultType = argType;
            }
            if (!frameNeverEmpty && !resultType->IsOptionalOrNull()) {
                resultType = ctx.MakeType<TOptionalExprType>(resultType);
            }
        }

        newItemTypes.push_back(ctx.MakeType<TItemExprType>(resultColName, resultType));
    }

    input->SetTypeAnn(ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(newItemTypes)));
    return TStatus::Ok;
}

TStatus AnnotateOpRoot(const TExprNode::TPtr& input, TExprContext& ctx) {
    Y_UNUSED(ctx);
    const TTypeAnnotationNode* inputType = input->ChildPtr(TKqpOpRoot::idx_Input)->GetTypeAnn();
    input->SetTypeAnn(inputType);
    return TStatus::Ok;
}

TStatus AnnotateOpTableEffect(const TExprNode::TPtr& input, TExprContext& ctx) {
    Y_UNUSED(ctx);
    input->SetTypeAnn(ctx.MakeType<TListExprType>(MakeKqpEffectType(ctx)));
    return TStatus::Ok;
}

bool IsStreamingAggregationOutputTableKeyType(const TTypeAnnotationNode& type) {
    switch (type.GetKind()) {
        case ETypeAnnotationKind::Data: {
            const auto slot = type.Cast<TDataExprType>()->GetSlot();
            return !(IsDataTypeTzDate(slot) && IsDataTypeBigDate(slot));
        }
        case ETypeAnnotationKind::Optional:
            return IsStreamingAggregationOutputTableKeyType(*type.Cast<TOptionalExprType>()->GetItemType());
        case ETypeAnnotationKind::List:
            return IsStreamingAggregationOutputTableKeyType(*type.Cast<TListExprType>()->GetItemType());
        case ETypeAnnotationKind::Tuple:
            for (const auto* item : type.Cast<TTupleExprType>()->GetItems()) {
                if (!IsStreamingAggregationOutputTableKeyType(*item)) {
                    return false;
                }
            }
            return true;
        case ETypeAnnotationKind::Dict: {
            const auto* const dict = type.Cast<TDictExprType>();
            return IsStreamingAggregationOutputTableKeyType(*dict->GetKeyType())
                && IsStreamingAggregationOutputTableKeyType(*dict->GetPayloadType());
        }
        case ETypeAnnotationKind::Void:
        case ETypeAnnotationKind::Null:
        case ETypeAnnotationKind::EmptyList:
        case ETypeAnnotationKind::EmptyDict:
            return true;
        default:
            return false;
    }
}

bool IsStreamingAggregationOutputTableStateType(const TTypeAnnotationNode& type) {
    switch (type.GetKind()) {
        case ETypeAnnotationKind::Pg:
            return NKikimr::NPg::TypeDescFromPgTypeId(type.Cast<TPgExprType>()->GetId()) != nullptr;
        case ETypeAnnotationKind::Optional:
            return IsStreamingAggregationOutputTableStateType(*type.Cast<TOptionalExprType>()->GetItemType());
        case ETypeAnnotationKind::List:
            return IsStreamingAggregationOutputTableStateType(*type.Cast<TListExprType>()->GetItemType());
        case ETypeAnnotationKind::Tuple:
            for (const auto* item : type.Cast<TTupleExprType>()->GetItems()) {
                if (!IsStreamingAggregationOutputTableStateType(*item)) {
                    return false;
                }
            }
            return true;
        case ETypeAnnotationKind::Struct:
            for (const auto* item : type.Cast<TStructExprType>()->GetItems()) {
                if (!IsStreamingAggregationOutputTableStateType(*item->GetItemType())) {
                    return false;
                }
            }
            return true;
        case ETypeAnnotationKind::Dict: {
            const auto* const dict = type.Cast<TDictExprType>();
            return IsStreamingAggregationOutputTableStateType(*dict->GetKeyType())
                && IsStreamingAggregationOutputTableStateType(*dict->GetPayloadType());
        }
        case ETypeAnnotationKind::Tagged:
            return IsStreamingAggregationOutputTableStateType(*type.Cast<TTaggedExprType>()->GetBaseType());
        case ETypeAnnotationKind::Variant:
            return IsStreamingAggregationOutputTableStateType(*type.Cast<TVariantExprType>()->GetUnderlyingType());
        case ETypeAnnotationKind::Data:
        case ETypeAnnotationKind::Void:
        case ETypeAnnotationKind::Null:
        case ETypeAnnotationKind::EmptyList:
        case ETypeAnnotationKind::EmptyDict:
            return true;
        default:
            return false;
    }
}

TStatus AnnotateKqpStreamingAggregation(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx, const TKikimrConfiguration& config) {
    if (!EnsureMinArgsCount(*input, 3, ctx) || !EnsureMaxArgsCount(*input, 4, ctx)) {
        return TStatus::Error;
    }

    // idx_Input

    const auto& inputStream = *input->Child(TKqpStreamingAggregation::idx_Input);
    if (IsEmptyList(inputStream)) {
        output = input->HeadPtr();
        return TStatus::Repeat;
    }

    if (const auto typeAnn = inputStream.GetTypeAnn(); typeAnn && typeAnn->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(typeAnn);
        return TStatus::Ok;
    }

    const TTypeAnnotationNode* itemType = nullptr;
    if (!EnsureNewSeqType<false>(inputStream, ctx, &itemType)) {
        return TStatus::Error;
    }

    if (IsIn({ETypeAnnotationKind::UniversalStruct, ETypeAnnotationKind::Universal}, itemType->GetKind())) {
        input->SetTypeAnn(ctx.MakeType<TUniversalExprType>());
        return TStatus::Ok;
    }

    if (!EnsureStructType(inputStream.Pos(), *itemType, ctx) || !EnsureComputableType(inputStream.Pos(), *itemType, ctx)) {
        return TStatus::Error;
    }

    if (const auto inputKind = inputStream.GetTypeAnn()->GetKind(); inputKind != ETypeAnnotationKind::Flow) {
        auto flow = ctx.NewCallable(inputStream.Pos(), "ToFlow", {input->ChildPtr(TKqpStreamingAggregation::idx_Input)});
        auto aggregation = ctx.ChangeChild(*input, TKqpStreamingAggregation::idx_Input, std::move(flow));
        output = ctx.NewCallable(input->Pos(), inputKind == ETypeAnnotationKind::List ? "ForwardList" : "FromFlow",
            {std::move(aggregation)});
        return TStatus::Repeat;
    }

    const auto* const rowType = itemType->Cast<TStructExprType>();

    // idx_Keys

    const auto& inputKeys = *input->Child(TKqpStreamingAggregation::idx_Keys);
    if (inputKeys.IsCallable("Void")) {
        TExprNodeList keys;
        keys.reserve(rowType->GetSize());
        for (const auto* item : rowType->GetItems()) {
            keys.push_back(ctx.NewAtom(inputKeys.Pos(), item->GetName()));
        }

        output = ctx.ChangeChild(*input, TKqpStreamingAggregation::idx_Keys, ctx.NewList(inputKeys.Pos(), std::move(keys)));
        return TStatus::Repeat;
    }

    bool isUniversal = false;
    if (const auto status = NormalizeTupleOfAtoms(input, TKqpStreamingAggregation::idx_Keys, output, ctx, isUniversal); status != TStatus::Ok) {
        return status;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.MakeType<TUniversalExprType>());
        return TStatus::Ok;
    }

    TVector<const TItemExprType*> columns;
    columns.reserve(inputKeys.ChildrenSize());
    for (const auto& key : inputKeys.Children()) {
        if (!EnsureAtom(*key, ctx)) {
            return TStatus::Error;
        }

        const TStringBuf keyName = key->Content();
        const auto member = NTypeAnnImpl::FindOrReportMissingMember(keyName, key->Pos(), *rowType, ctx);
        if (!member) {
            return TStatus::Error;
        }

        const auto* keyType = rowType->GetItems()[*member]->GetItemType();
        if (!keyType->IsHashable() || !keyType->IsEquatable()) {
            ctx.AddError(TIssue(ctx.GetPosition(key->Pos()), TStringBuilder() << "Expected hashable and equatable type for key column: " << keyName << ", but got: " << *keyType));
            return TStatus::Error;
        }

        columns.push_back(ctx.MakeType<TItemExprType>(keyName, keyType));
    }

    // idx_Handlers

    const auto handlers = input->ChildPtr(TKqpStreamingAggregation::idx_Handlers);
    if (const auto typeAnn = handlers->GetTypeAnn(); typeAnn && typeAnn->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(typeAnn);
        return TStatus::Ok;
    }

    if (!EnsureTuple(*handlers, ctx)) {
        return TStatus::Error;
    }

    for (const auto& handler : handlers->Children()) {
        if (!EnsureTupleMinSize(*handler, 2, ctx) || !EnsureTupleMaxSize(*handler, 3, ctx)) {
            return TStatus::Error;
        }

        // Handler name

        const auto names = handler->HeadPtr();
        if (!names->IsAtom() && !names->IsList()) {
            ctx.AddError(TIssue(ctx.GetPosition(names->Pos()), TStringBuilder() << "Expected atom or tuple, but got: " << names->Type()));
            return TStatus::Error;
        }

        if (names->IsList() && (!EnsureTupleMinSize(*names, 1, ctx) || !EnsureTupleOfAtoms(*names, ctx))) {
            return TStatus::Error;
        }

        // Handler distinct settings

        if (handler->ChildrenSize() == 3) {
            ctx.AddError(TIssue(ctx.GetPosition(handler->Pos()), "DISTINCT aggregation is not supported for mode: KqpStreamingAggregation"));
            return TStatus::Error;
        }

        // Handler trait

        const auto trait = handler->ChildPtr(TCoAggregateTuple::idx_Trait);
        if (const auto typeAnn = trait->GetTypeAnn(); typeAnn && typeAnn->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(typeAnn);
            return TStatus::Ok;
        }

        if (!TCoAggregationTraits::Match(trait.Get())) {
            ctx.AddError(TIssue(ctx.GetPosition(trait->Pos()), "Expected aggregation traits"));
            return TStatus::Error;
        }

        const auto& traitItemType = *trait->Child(TCoAggregationTraits::idx_ItemType);
        const auto* const traitRowType = traitItemType.GetTypeAnn()->Cast<TTypeExprType>()->GetType();
        if (!EnsureStructType(traitItemType.Pos(), *traitRowType, ctx)) {
            return TStatus::Error;
        }

        if (!IsFieldSubset(*traitRowType->Cast<TStructExprType>(), *rowType)) {
            ctx.AddError(TIssue(ctx.GetPosition(traitItemType.Pos()), TStringBuilder()
                << "Aggregation traits input type must be a subset of the streaming input row type, with matching field types: "
                << *traitRowType << " vs " << *itemType));
            return TStatus::Error;
        }

        const auto& update = *trait->Child(TCoAggregationTraits::idx_UpdateHandler);
        if (update.Tail().IsCallable("Void")) {
            ctx.AddError(TIssue(ctx.GetPosition(update.Pos()), "Update handler must be specified for streaming aggregation"));
            return TStatus::Error;
        }

        // Core traits skip this check when Merge is absent, but streaming compiles Save/Load in every mode.
        const auto& save = *trait->Child(TCoAggregationTraits::idx_SaveHandler);
        if (!EnsureComputableType(save.Pos(), *save.GetTypeAnn(), ctx)) {
            return TStatus::Error;
        }

        // AggregationTraits has already validated the state and handler lambda types
        const auto* finish = trait->Child(TCoAggregationTraits::idx_FinishHandler);
        const TTypeAnnotationNode* finishType = finish->GetTypeAnn();

        if (names->IsList()) {
            const bool optional = finishType->GetKind() == ETypeAnnotationKind::Optional;
            if (optional) {
                finishType = finishType->Cast<TOptionalExprType>()->GetItemType();
            }

            if (!EnsureTupleType(finish->Pos(), *finishType, ctx)) {
                return TStatus::Error;
            }

            const auto* const tupleType = finishType->Cast<TTupleExprType>();
            if (tupleType->GetSize() != names->ChildrenSize()) {
                ctx.AddError(TIssue(ctx.GetPosition(finish->Pos()), TStringBuilder()
                    << "Expected tuple type of size: " << names->ChildrenSize() << ", but got: " << tupleType->GetSize()));
                return TStatus::Error;
            }

            for (TExprNode::TListType::size_type i = 0; i < tupleType->GetSize(); ++i) {
                const auto* fieldType = tupleType->GetItems()[i];
                if ((optional || !inputKeys.ChildrenSize()) && !fieldType->IsOptionalOrNull()) {
                    fieldType = ctx.MakeType<TOptionalExprType>(fieldType);
                }

                columns.push_back(ctx.MakeType<TItemExprType>(names->Child(i)->Content(), fieldType));
            }
        } else {
            if (!inputKeys.ChildrenSize()) {
                if (const auto* const defaultValue = trait->Child(TCoAggregationTraits::idx_DefVal); !defaultValue->IsCallable("Null")) {
                    // MiniKQL Coalesce does not insert the implicit conversions allowed by core traits.
                    const auto* const finishItemType = RemoveOptionalType(finishType);
                    const auto defaultItemType = defaultValue->GetTypeAnn();
                    const bool compatible = IsSameAnnotation(*finishItemType, *defaultItemType)
                        || ((finishType->GetKind() == ETypeAnnotationKind::Optional || finishType->GetKind() == ETypeAnnotationKind::Pg)
                            && IsSameAnnotation(*finishItemType, *RemoveOptionalType(defaultItemType)));
                    if (!compatible) {
                        ctx.AddError(TIssue(ctx.GetPosition(defaultValue->Pos()), TStringBuilder()
                            << "Default value type requires an unsupported conversion in streaming aggregation: "
                            << *finishType << " vs " << *defaultValue->GetTypeAnn()));
                        return TStatus::Error;
                    }
                    finishType = defaultValue->GetTypeAnn();
                } else if (!finishType->IsOptionalOrNull()) {
                    finishType = ctx.MakeType<TOptionalExprType>(finishType);
                }
            }

            columns.push_back(ctx.MakeType<TItemExprType>(names->Content(), finishType));
        }
    }

    auto resultType = ctx.MakeType<TStructExprType>(columns);
    if (!resultType->Validate(input->Pos(), ctx)) {
        return TStatus::Error;
    }

    // idx_Settings

    if (input->ChildrenSize() == TKqpStreamingAggregation::idx_Settings) {
        auto children = input->ChildrenList();
        children.push_back(ctx.NewList(input->Pos(), {}));
        output = ctx.ChangeChildren(*input, std::move(children));
        return TStatus::Repeat;
    }

    const auto settings = input->ChildPtr(TKqpStreamingAggregation::idx_Settings);
    if (const auto typeAnn = settings->GetTypeAnn(); typeAnn && typeAnn->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(typeAnn);
        return TStatus::Ok;
    }

    TExprNode::TPtr normalizedSettings;
    if (const auto status = NormalizeKeyValueTuples(settings, /* startIndex */ 0, normalizedSettings, ctx); status != TStatus::Ok) {
        if (status == TStatus::Repeat) {
            output = ctx.ChangeChild(*input, TKqpStreamingAggregation::idx_Settings, std::move(normalizedSettings));
        }
        return status;
    }

    if (!EnsureTuple(*settings, ctx)) {
        return TStatus::Error;
    }

    TExprNode::TPtr outputColumns;
    for (TExprNode::TListType::size_type i = 0; i < settings->ChildrenSize(); ++i) {
        const auto setting = settings->Child(i);
        if (!EnsureTupleMinSize(*setting, 1, ctx) || !EnsureAtom(setting->Head(), ctx)) {
            return TStatus::Error;
        }

        const TStringBuf name = setting->Head().Content();
        if (name == "state_table_path") {
            if (!EnsureTupleSize(*setting, 2, ctx) || !EnsureAtom(setting->Tail(), ctx)) {
                return TStatus::Error;
            }

            const TString tablePath(setting->Tail().Content());
            if (!tablePath.empty() && !config.FeatureFlags.GetEnableStreamingAggregationAdvanced()) {
                ctx.AddError(TIssue(ctx.GetPosition(setting->Tail().Pos()),
                    "Streaming aggregation with a state table requires EnableStreamingAggregationAdvanced"));
                return TStatus::Error;
            }

            if (NKikimr::PathPartBrokenAt(tablePath, "/") != tablePath.end()) {
                ctx.AddError(TIssue(ctx.GetPosition(setting->Tail().Pos()),
                    "Invalid streaming aggregation state table path: only ASCII letters, digits, '/', '-', '_', and '.' are allowed"));
                return TStatus::Error;
            }
        } else if (name == "output_state_table") {
            // (table path, output-column mapping)
            if (!EnsureTupleSize(*setting, 2, ctx) || !EnsureTupleSize(setting->Tail(), 2, ctx)
                || !EnsureAtom(setting->Tail().Head(), ctx) || !EnsureTuple(setting->Tail().Tail(), ctx)) {
                return TStatus::Error;
            }

            const TString tablePath(setting->Tail().Head().Content());
            if (tablePath.empty() || NKikimr::PathPartBrokenAt(tablePath, "/") != tablePath.end()) {
                ctx.AddError(TIssue(ctx.GetPosition(setting->Pos()), "Invalid streaming aggregation output state table path"));
                return TStatus::Error;
            }

            for (const auto& key : inputKeys.Children()) {
                const auto* const keyType = rowType->FindItemType(key->Content());
                if (!IsStreamingAggregationOutputTableKeyType(*keyType)) {
                    ctx.AddError(TIssue(ctx.GetPosition(key->Pos()), TStringBuilder()
                        << "Unsupported key type for streaming aggregation output state table, column: "
                        << key->Content() << ", type: " << *keyType));
                    return TStatus::Error;
                }
            }

            THashSet<TStringBuf> mappedColumns;
            THashSet<TStringBuf> tableColumns;
            for (const auto& mapping : setting->Tail().Child(1)->Children()) {
                if (!EnsureTupleSize(*mapping, 2, ctx) || !EnsureAtom(mapping->Head(), ctx) || !EnsureAtom(mapping->Tail(), ctx)) {
                    return TStatus::Error;
                }
                if (!resultType->FindItemType(mapping->Head().Content()) || mapping->Tail().Content().empty()
                    || !mappedColumns.insert(mapping->Head().Content()).second || !tableColumns.insert(mapping->Tail().Content()).second) {
                    ctx.AddError(TIssue(ctx.GetPosition(mapping->Pos()), "Invalid streaming aggregation output state column mapping"));
                    return TStatus::Error;
                }
            }

            for (const auto* column : resultType->GetItems()) {
                if (!mappedColumns.contains(column->GetName())) {
                    ctx.AddError(TIssue(ctx.GetPosition(setting->Pos()), TStringBuilder()
                        << "Missing streaming aggregation output state column mapping for: " << column->GetName()));
                    return TStatus::Error;
                }
            }

            TExprNodeList normalizedHandlers;
            for (ui32 handlerIndex = 0; handlerIndex < handlers->ChildrenSize(); ++handlerIndex) {
                const auto& handler = *handlers->Child(handlerIndex);
                if (!handler.Head().IsAtom()) {
                    ctx.AddError(TIssue(ctx.GetPosition(handler.Pos()),
                        "Streaming aggregation output state tables require one column per handler; tuple splitting is not supported"));
                    return TStatus::Error;
                }

                const auto& trait = *handler.Child(TCoAggregateTuple::idx_Trait);
                const auto& finish = *trait.Child(TCoAggregationTraits::idx_FinishHandler);
                const auto& save = *trait.Child(TCoAggregationTraits::idx_SaveHandler);
                const auto& load = *trait.Child(TCoAggregationTraits::idx_LoadHandler);
                const auto& merge = *trait.Child(TCoAggregationTraits::idx_MergeHandler);

                if (merge.Tail().IsCallable("Void")) {
                    ctx.AddError(TIssue(ctx.GetPosition(merge.Pos()), "Merge handler must be specified for streaming aggregation tied to an output state table"));
                    return TStatus::Error;
                }

                if (IsIdentityLambda(finish)) {
                    if (!IsIdentityLambda(save) || !IsIdentityLambda(load)) {
                        auto children = trait.ChildrenList();
                        children[TCoAggregationTraits::idx_SaveHandler] = ctx.DeepCopyLambda(finish);
                        children[TCoAggregationTraits::idx_LoadHandler] = ctx.DeepCopyLambda(finish);
                        if (normalizedHandlers.empty()) {
                            normalizedHandlers = handlers->ChildrenList();
                        }
                        normalizedHandlers[handlerIndex] = ctx.ChangeChild(handler, TCoAggregateTuple::idx_Trait,
                            ctx.ChangeChildren(trait, std::move(children)));
                    }
                } else {
                    const TExprNode* lhs = &finish;
                    const TExprNode* rhs = &save;
                    if (!CompareExprTrees(lhs, rhs)) {
                        ctx.AddError(TIssue(ctx.GetPosition(finish.Pos()), "Streaming aggregation output state tables require an identity finalizer or a finalizer equal to serialization"));
                        return TStatus::Error;
                    }
                }
            }

            if (!normalizedHandlers.empty()) {
                output = ctx.ChangeChild(*input, TKqpStreamingAggregation::idx_Handlers, ctx.NewList(handlers->Pos(), std::move(normalizedHandlers)));
                return TStatus::Repeat;
            }
        } else if (name == "output_columns") {
            if (!EnsureTupleSize(*setting, 2, ctx)) {
                return TStatus::Error;
            }

            TExprNode::TPtr normalizedSetting;
            if (const auto status = NormalizeTupleOfAtoms(settings->ChildPtr(i), 1, normalizedSetting, ctx, isUniversal); status != TStatus::Ok) {
                if (status == TStatus::Repeat) {
                    auto newSettings = ctx.ChangeChild(*settings, i, std::move(normalizedSetting));
                    output = ctx.ChangeChild(*input, TKqpStreamingAggregation::idx_Settings, std::move(newSettings));
                }
                return status;
            }

            if (isUniversal) {
                input->SetTypeAnn(ctx.MakeType<TUniversalExprType>());
                return TStatus::Ok;
            }

            outputColumns = setting->ChildPtr(1);
        } else {
            ctx.AddError(TIssue(ctx.GetPosition(setting->Head().Pos()), TStringBuilder() << "Unexpected setting: " << name));
            return TStatus::Error;
        }
    }

    const auto stateTablePath = GetSetting(*settings, "state_table_path");
    const auto outputStateTable = GetSetting(*settings, "output_state_table");
    if (outputStateTable || (stateTablePath && !stateTablePath->Tail().Content().empty()) || !config.DisableCheckpoints.Get().GetOrElse(false)) {
        for (const auto& handler : handlers->Children()) {
            const auto& save = *handler->Child(TCoAggregateTuple::idx_Trait)->Child(TCoAggregationTraits::idx_SaveHandler);
            if (!EnsurePersistableType(save.Pos(), *save.GetTypeAnn(), ctx)) {
                return TStatus::Error;
            }

            if (outputStateTable && !IsStreamingAggregationOutputTableStateType(*save.GetTypeAnn())) {
                ctx.AddError(TIssue(ctx.GetPosition(save.Pos()), TStringBuilder()
                    << "Unsupported saved state type for streaming aggregation output state table, column: "
                    << handler->Head().Content() << ", type: " << *save.GetTypeAnn()));
                return TStatus::Error;
            }
        }
    }

    if (outputColumns) {
        THashSet<TStringBuf> outputColumnNames;
        for (const auto& column : outputColumns->Children()) {
            if (!resultType->FindItemType(column->Content())) {
                ctx.AddError(TIssue(ctx.GetPosition(column->Pos()), TStringBuilder() << "Unknown output column " << column->Content()));
                return TStatus::Error;
            }
            outputColumnNames.insert(column->Content());
        }
        EraseIf(columns, [&](const auto* item) { return !outputColumnNames.contains(item->GetName()); });
        resultType = ctx.MakeType<TStructExprType>(columns);
    }

    input->SetTypeAnn(ctx.MakeType<TFlowExprType>(resultType));
    return TStatus::Ok;
}

class TKiTypeAnnotationTransformer final : public TVisitorTransformerBase {
public:
    TKiTypeAnnotationTransformer(const TString& cluster, TIntrusivePtr<TKikimrTablesData> tablesData, TKikimrConfiguration::TPtr config)
        : TVisitorTransformerBase(/* failOnUnknown */ true)
        , Cluster(cluster)
        , TablesData(std::move(tablesData))
        , Config(std::move(config))
    {
        AddHandler({TKqpTable::CallableName()}, HndlInt(&AnnotateTable));
        AddHandler({
            TKqlReadTable::CallableName(),
            TKqpReadTable::CallableName(),
            TKqlReadTableIndex::CallableName(),
            TKqpWideReadTable::CallableName(),
        }, HndlInt(&AnnotateReadTable));
        AddHandler({
            TKqlReadTableRanges::CallableName(),
            TKqpReadTableRanges::CallableName(),
            TKqpWideReadTableRanges::CallableName(),
            TKqpReadOlapTableRanges::CallableName(),
            TKqpWideReadOlapTableRanges::CallableName(),
            TKqpBlockReadOlapTableRanges::CallableName(),
            TKqlReadTableIndexRanges::CallableName(),
        }, HndlInt(&AnnotateReadTableRanges));
        AddHandler({
            TKqpReadTableFullTextIndex::CallableName(),
            TKqlReadTableFullTextIndex::CallableName(),
        }, HndlInt(&AnnotateReadTableFullTextIndex));
        AddHandler({TKqlReadTableVectorIndex::CallableName()}, HndlInt(&AnnotateReadTableVectorIndex));
        AddHandler({TKqpCnVectorSearch::CallableName()}, HndlInt(&AnnotateVectorSearchConnection));
        AddHandler({
            TKqpLookupTable::CallableName(),
            TKqlStreamLookupTable::CallableName(),
            TKqlStreamLookupIndex::CallableName(),
        }, HndlInt(&AnnotateLookupTable));
        AddHandler({
            TKqlKeyInc::CallableName(),
            TKqlKeyExc::CallableName(),
        }, Hndl(&AnnotateKeyTuple));
        AddHandler({TKqlFillTable::CallableName()}, Hndl(&AnnotateFillTable));
        AddHandler({
            TKqlUpsertRows::CallableName(),
            TKqlInsertOnConflictUpdateRows::CallableName(),
            TKqlUpsertRowsIndex::CallableName(),
        }, HndlInt(&AnnotateUpsertRows));
        AddHandler({
            TKqlInsertRows::CallableName(),
            TKqlInsertRowsIndex::CallableName(),
        }, HndlInt(&AnnotateInsertRows));
        AddHandler({
            TKqlUpdateRows::CallableName(),
            TKqlUpdateRowsIndex::CallableName(),
        }, HndlInt(&AnnotateUpdateRows));
        AddHandler({
            TKqlDeleteRows::CallableName(),
            TKqlDeleteRowsIndex::CallableName(),
        }, HndlInt(&AnnotateDeleteRows));
        AddHandler({
            TKqpOlapAnd::CallableName(),
            TKqpOlapOr::CallableName(),
            TKqpOlapXor::CallableName(),
        }, Hndl(&AnnotateOlapBinaryLogicOperator));
        AddHandler({TKqpOlapNot::CallableName()}, Hndl(&AnnotateOlapUnaryLogicOperator));
        AddHandler({TKqpOlapProjection::CallableName()}, Hndl(&AnnotateOlapProjection));
        AddHandler({TKqpOlapProjections::CallableName()}, Hndl(&AnnotateOlapProjections));
        AddHandler({TKqpPredicateClosure::CallableName()}, Hndl(&AnnotateKqpPredicateClosure));
        AddHandler({TKqpOlapFilter::CallableName()}, Hndl(&AnnotateOlapFilter));
        AddHandler({TKqpOlapApplyColumnArg::CallableName()}, Hndl(&AnnotateOlapApplyColumnArg));
        AddHandler({TKqpOlapApply::CallableName()}, Hndl(&AnnotateOlapApply));
        AddHandler({TKqpOlapUdf::CallableName()}, Hndl(&AnnotateOlapUdf));
        AddHandler({TKqpOlapAgg::CallableName()}, Hndl(&AnnotateOlapAgg));
        AddHandler({TKqpOlapDistinct::CallableName()}, Hndl(&AnnotateOlapDistinct));
        AddHandler({TKqpOlapExtractMembers::CallableName()}, Hndl(&AnnotateOlapExtractMembers));
        AddHandler({TKqpOlapJsonValue::CallableName()}, Hndl(&AnnotateOlapJsonValue));
        AddHandler({TKqpOlapJsonExists::CallableName()}, Hndl(&AnnotateOlapJsonExists));
        AddHandler({TKqpCnSequencer::CallableName()}, HndlInt(&AnnotateSequencerConnection));
        AddHandler({TKqpCnStreamLookup::CallableName()}, HndlInt(&AnnotateStreamLookupConnection));
        AddHandler({TKqpCnVectorResolve::CallableName()}, HndlInt(&AnnotateVectorResolveConnection));
        AddHandler({
            TKqlIndexLookupJoin::CallableName(),
            TKqpIndexLookupJoin::CallableName(),
        }, Hndl(&AnnotateIndexLookupJoin));
        AddHandler({TKqpTxResultBinding::CallableName()}, Hndl(&AnnotateKqpTxResultBinding));
        AddHandler({TKqpTxInternalBinding::CallableName()}, Hndl(&AnnotateKqpTxInternalBinding));
        AddHandler({TKqpPhysicalTx::CallableName()}, Hndl(&AnnotateKqpPhysicalTx));
        AddHandler({TKqpPhysicalQuery::CallableName()}, HndlInt(&AnnotateKqpPhysicalQuery));
        AddHandler({TKqpWriteConstraint::CallableName()}, Hndl(&AnnotateWriteConstraint));
        AddHandler({TKqlSequencer::CallableName()}, HndlInt(&AnnotateSequencer));
        AddHandler({TKqpProgram::CallableName()}, Hndl(&AnnotateKqpProgram));
        AddHandler({TKqpEnsure::CallableName()}, Hndl(&AnnotateKqpEnsure));
        AddHandler({TKqpLockAndCheck::CallableName()}, HndlInt(&AnnotateKqpLockAndCheck));
        AddHandler({TFulltextAnalyze::CallableName()}, Hndl(&AnnotateFulltextAnalyze));
        AddHandler({TKqpFulltextOptionsError::CallableName()}, Hndl(&AnnotateFulltextOptionsError));
        AddHandler({TKqpStreamEnumerate::CallableName()}, Hndl(&AnnotateKqpStreamEnumerate));
        AddHandler({TKqpStreamingAggregation::CallableName()}, Hndl(&TKiTypeAnnotationTransformer::HandleStreamingAggregation));
        AddHandler({TKqpReadTableFullTextIndexSourceSettings::CallableName()}, HndlInt(&AnnotateReadTableFullTextIndexSourceSettings));
        AddHandler({TKqpReadRangesSourceSettings::CallableName()}, HndlInt(&AnnotateKqpSourceSettings));
        AddHandler({TKqpReadSysViewSourceSettings::CallableName()}, HndlInt(&AnnotateSysViewSourceSettings));
        AddHandler({TKqlExternalEffect::CallableName()}, Hndl(&AnnotateExternalEffect));
        AddHandler({TKqlUnsafeTruncate::CallableName()}, Hndl(&AnnotateUnsafeTruncate));
        AddHandler({TKqpTableTruncateSettings::CallableName()}, Hndl(&AnnotateTableTruncateSettings));
        AddHandler({TKqpSinkEffect::CallableName()}, Hndl(&AnnotateKqpSinkEffect));
        AddHandler({TKqlReturningList::CallableName()}, HndlInt(&AnnotateReturningList));
        AddHandler({TKqpTableSinkSettings::CallableName()}, Hndl(&AnnotateTableSinkSettings));
        AddHandler({
            TKqpExprSublink::CallableName(),
            TKqpExistsSublink::CallableName(),
            TKqpInSublink::CallableName(),
        }, Hndl(&AnnotateSublinkBase));
        AddHandler({TKqpInfuseDependents::CallableName()}, Hndl(&AnnotateInfuseDependents));
        AddHandler({TKqpOpRead::CallableName()}, HndlInt(&AnnotateOpRead));
        AddHandler({TKqpOpEmptySource::CallableName()}, Hndl(&AnnotateOpEmptySource));
        AddHandler({TKqpOpMapElementLambda::CallableName()}, Hndl(&AnnotateOpMapElementLambda));
        AddHandler({TKqpOpMapElementRename::CallableName()}, Hndl(&AnnotateOpMapElementRename));
        AddHandler({TKqpOpMap::CallableName()}, Hndl(&AnnotateOpMap));
        AddHandler({TKqpOpProject::CallableName()}, Hndl(&AnnotateOpProject));
        AddHandler({TKqpOpFilter::CallableName()}, Hndl(&AnnotateOpFilter));
        AddHandler({TKqpOpJoinFilter::CallableName()}, Hndl(&AnnotateOpJoinFilter));
        AddHandler({TKqpOpJoin::CallableName()}, Hndl(&AnnotateOpJoin));
        AddHandler({TKqpOpSetOp::CallableName()}, Hndl(&AnnotateOpSetOp));
        AddHandler({TKqpOpLimit::CallableName()}, Hndl(&AnnotateOpLimit));
        AddHandler({TKqpOpSortElement::CallableName()}, Hndl(&AnnotateOpSortElement));
        AddHandler({TKqpOpSort::CallableName()}, Hndl(&AnnotateOpSort));
        AddHandler({TKqpOpReplaceAlias::CallableName()}, Hndl(&AnnotateOpReplaceAlias));
        AddHandler({TKqpOpReplaceColumns::CallableName()}, Hndl(&AnnotateOpReplaceColumns));
        AddHandler({TKqpOpAggregate::CallableName()}, Hndl(&AnnotateOpAggregate));
        AddHandler({TKqpOpGroupingSets::CallableName()}, Hndl(&AnnotateOpGroupingSets));
        AddHandler({TKqpOpWindow::CallableName()}, Hndl(&AnnotateOpWindow));
        AddHandler({TKqpOpRoot::CallableName()}, Hndl(&AnnotateOpRoot));
        AddHandler({TKqpOpTableEffect::CallableName()}, Hndl(&AnnotateOpTableEffect));
    }

private:
    TStatus HandleStreamingAggregation(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        return AnnotateKqpStreamingAggregation(input, output, ctx, *Config);
    }

    THandler HndlInt(TStatus (*handler)(const TExprNode::TPtr&, TExprContext&, const TString& cluster, const TKikimrTablesData&)) {
        return [handler, this](TExprNode::TPtr input, TExprNode::TPtr& /*output*/, TExprContext& ctx) {
            return handler(input, ctx, Cluster, *TablesData);
        };
    }

    THandler HndlInt(TStatus (*handler)(const TExprNode::TPtr&, TExprContext&, const TString& cluster, const TKikimrTablesData&, bool withSystemColumns)) {
        return [handler, this, withSystemColumns = Config->SystemColumnsEnabled()](TExprNode::TPtr input, TExprNode::TPtr& /*output*/, TExprContext& ctx) {
            return handler(input, ctx, Cluster, *TablesData, withSystemColumns);
        };
    }

    THandler HndlInt(TStatus (*handler)(const TExprNode::TPtr&, TExprContext&, const TKikimrConfiguration&)) {
        return [handler, this](TExprNode::TPtr input, TExprNode::TPtr& /*output*/, TExprContext& ctx) {
            return handler(input, ctx, *Config);
        };
    }

    const TString Cluster;
    const TIntrusivePtr<TKikimrTablesData> TablesData;
    const TKikimrConfiguration::TPtr Config;
};

} // anonymous namespace

THolder<TVisitorTransformerBase> CreateKqpTypeAnnotationTransformer(const TString& cluster, TIntrusivePtr<TKikimrTablesData> tablesData, TKikimrConfiguration::TPtr config) {
    return MakeHolder<TKiTypeAnnotationTransformer>(cluster, std::move(tablesData), std::move(config));
}

TAutoPtr<IGraphTransformer> CreateKqpCheckQueryTransformer() {
    return CreateFunctorTransformer(
        [](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) -> TStatus {
            output = input;

            YQL_ENSURE(TMaybeNode<TKqlQuery>(input));

            auto query = TKqlQuery(input);
            for (const auto& result : query.Results()) {
                if (!EnsureTupleSize(result.MutableRef(), 2, ctx)) {
                    return TStatus::Error;
                }
                if (!EnsureListType(result.Value().Ref(), ctx)) {
                    return TStatus::Error;
                }
            }

            return TStatus::Ok;
        });
}

} // namespace NKikimr::NKqp::NOpt
