#include "kqp_opt_generated_columns.h"

#include "kqp_opt_impl.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>

#include <algorithm>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NNodes;

namespace {

bool IsVirtualGeneratedColumn(const TKikimrColumnMetadata* column) {
    return column && column->IsDefaultFromExpression() && !column->DefaultExpression->Stored;
}

TVector<TString> GetMissingStoredGeneratedDeps(const TVector<const TKikimrColumnMetadata*>& generatedColumns,
    const THashSet<TStringBuf>& inputColumnsSet, const THashSet<TString>& generateColumnsIfInsert)
{
    THashSet<TString> generatedNames;
    for (const auto* colMeta : generatedColumns) {
        generatedNames.insert(colMeta->Name);
    }

    THashSet<TString> missing;
    for (const auto* colMeta : generatedColumns) {
        for (const auto& dep : colMeta->DefaultExpression->Dependencies) {
            if ((!inputColumnsSet.contains(dep) || generateColumnsIfInsert.contains(dep)) && !generatedNames.contains(dep)) {
                missing.insert(dep);
            }
        }
    }

    TVector<TString> result(missing.begin(), missing.end());
    std::ranges::sort(result);
    return result;
}

std::pair<TExprBase, TCoAtomList> BuildStoredGeneratedColumnsInline(const TExprBase& input, const TCoAtomList& inputColumns,
    const TVector<const TKikimrColumnMetadata*>& generatedColumns, const TKikimrTableDescription& table, TPositionHandle pos,
    TExprContext& ctx)
{
    THashSet<TString> generatedNames;
    THashSet<TStringBuf> inputColumnsSet;
    for (const auto* colMeta : generatedColumns) {
        generatedNames.insert(colMeta->Name);
    }
    for (const auto& col : inputColumns) {
        inputColumnsSet.insert(col.Value());
    }

    auto rowArg = Build<TCoArgument>(ctx, pos).Name("row").Done();
    TExprBase generatedInputRow = rowArg;

    const THashSet<TString> generateColumnsIfInsert;
    auto absentDeps = GetMissingStoredGeneratedDeps(generatedColumns, inputColumnsSet, generateColumnsIfInsert);
    if (!absentDeps.empty()) {
        TVector<TExprBase> mergedMembers;
        for (const auto& col : inputColumns) {
            mergedMembers.push_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name(col)
                    .Value<TCoMember>()
                        .Struct(rowArg)
                        .Name().Build(col.Value())
                        .Build()
                    .Done());
        }

        for (const auto& dep : absentDeps) {
            const auto* columnType = table.GetColumnType(dep);
            YQL_ENSURE(columnType, "Unknown generated dependency column " << dep);

            const auto* optionalType = columnType->IsOptionalOrNull()
                ? columnType
                : ctx.MakeType<TOptionalExprType>(columnType);

            mergedMembers.push_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name().Build(dep)
                    .Value<TCoNothing>()
                        .OptionalType(NCommon::BuildTypeExpr(pos, *optionalType, ctx))
                        .Build()
                    .Done());
        }

        generatedInputRow = Build<TCoAsStruct>(ctx, pos).Add(mergedMembers).Done();
    }

    TVector<TCoAtom> allColumns;
    TVector<TExprBase> allMembers;

    for (const auto& col : inputColumns) {
        if (generatedNames.contains(TString(col.Value()))) {
            continue;
        }

        allColumns.push_back(col);
        allMembers.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name(col)
                .Value<TCoMember>()
                    .Struct(rowArg)
                    .Name().Build(col.Value())
                    .Build()
                .Done());
    }

    auto [genColumnNames, genColumnMembers] = BuildGeneratedColumnMembers(generatedColumns, table, generatedInputRow, pos, ctx);
    for (auto& name : std::move(genColumnNames)) {
        allColumns.push_back(std::move(name));
    }
    for (auto& member : std::move(genColumnMembers)) {
        allMembers.push_back(std::move(member));
    }

    auto writeData = Build<TCoMap>(ctx, pos)
        .Input(input)
        .Lambda()
            .Args({rowArg})
            .Body<TCoAsStruct>()
                .Add(allMembers)
                .Build()
            .Build()
        .Done();

    auto columnList = Build<TCoAtomList>(ctx, pos)
        .Add(allColumns)
        .Done();

    return {writeData, columnList};
}

std::pair<TExprBase, TCoAtomList> BuildStoredGeneratedColumnsViaStreamLookup(const TExprBase& input, const TCoAtomList& inputColumns,
    const TVector<const TKikimrColumnMetadata*>& generatedColumns, const TVector<TString>& missingDeps,
    const THashSet<TString>& generateColumnsIfInsert, const TKikimrTableDescription& table, bool dropRowsAbsentFromTable,
    TPositionHandle pos, TExprContext& ctx)
{
    const auto& pk = table.Metadata->KeyColumnNames;

    THashSet<TString> generatedNames;
    THashSet<TStringBuf> inputColumnsSet;

    for (const auto* colMeta : generatedColumns) {
        generatedNames.insert(colMeta->Name);
    }

    for (const auto& col : inputColumns) {
        inputColumnsSet.insert(col.Value());
    }

    THashSet<TStringBuf> missingDepsSet;
    for (const auto& dep : missingDeps) {
        missingDepsSet.insert(dep);
    }

    auto rowArg = Build<TCoArgument>(ctx, pos).Name("input_row").Done();
    TVector<TExprBase> keyMembers;
    keyMembers.reserve(pk.size());
    for (const auto& key : pk) {
        keyMembers.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(key)
                .Value<TCoMember>()
                    .Struct(rowArg)
                    .Name().Build(key)
                    .Build()
                .Done());
    }

    auto lookupKeys = Build<TCoMap>(ctx, pos)
        .Input(input)
        .Lambda()
            .Args({rowArg})
            .Body<TExprList>()
                .Add(rowArg)
                .Add<TCoJust>()
                    .Input<TCoAsStruct>()
                        .Add(keyMembers)
                        .Build()
                    .Build()
                .Build()
            .Build()
        .Done();

    // Columns to fetch from the table: primary key + the missing dependency columns
    TVector<TCoAtom> lookupColumnNodes;
    lookupColumnNodes.reserve(pk.size() + missingDeps.size());

    THashSet<TStringBuf> seen;
    for (const auto& key : pk) {
        if (seen.insert(key).second) {
            lookupColumnNodes.push_back(TCoAtom(ctx.NewAtom(pos, key)));
        }
    }

    for (const auto& dep : missingDeps) {
        if (seen.insert(dep).second) {
            lookupColumnNodes.push_back(TCoAtom(ctx.NewAtom(pos, dep)));
        }
    }

    auto lookupColumns = Build<TCoAtomList>(ctx, pos).Add(lookupColumnNodes).Done();

    TKqpStreamLookupSettings lookupSettings;
    lookupSettings.Strategy = EStreamLookupStrategyType::LookupJoinRows;
    // A write addresses the full primary key, including NULL components.
    lookupSettings.AllowNullKeysPrefixSize = pk.size();

    auto joined = Build<TKqlStreamLookupTable>(ctx, pos)
        .Table(BuildTableMeta(table, pos, ctx))
        .LookupKeys(lookupKeys)
        .Columns(lookupColumns)
        .Settings(lookupSettings.BuildNode(ctx, pos))
        .Done();

    auto joinArg = Build<TCoArgument>(ctx, pos).Name("joined_row").Done();
    auto leftRow = Build<TCoNth>(ctx, pos).Tuple(joinArg).Index().Build("0").Done();
    auto fetchedOpt = Build<TCoNth>(ctx, pos).Tuple(joinArg).Index().Build("1").Done();

    TVector<TExprBase> mergedMembers;
    for (const auto& col : inputColumns) {
        if (generatedNames.contains(TString(col.Value())) || missingDepsSet.contains(col.Value())) {
            continue;
        }

        mergedMembers.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name(col)
                .Value<TCoMember>()
                    .Struct(leftRow)
                    .Name().Build(col.Value())
                    .Build()
                .Done());
    }

    auto presentRowArg = Build<TCoArgument>(ctx, pos).Name("present_row").Done();

    for (const auto& dep : missingDeps) {
        const auto* columnType = table.GetColumnType(dep);
        YQL_ENSURE(columnType, "Unknown generated dependency column " << dep);

        TExprBase depValue = Build<TCoMember>(ctx, pos)
            .Struct(presentRowArg)
            .Name().Build(dep)
            .Done();

        if (!dropRowsAbsentFromTable) {
            auto fetchedArg = Build<TCoArgument>(ctx, pos).Name("fetched_row").Done();
            auto fetchedMember = Build<TCoMember>(ctx, pos)
                .Struct(fetchedArg)
                .Name().Build(dep)
                .Done();

            if (generateColumnsIfInsert.contains(dep) && inputColumnsSet.contains(dep)) {
                auto inputMember = Build<TCoMember>(ctx, pos)
                    .Struct(leftRow)
                    .Name().Build(dep)
                    .Done();

                depValue = Build<TCoIfPresent>(ctx, pos)
                    .Optional(fetchedOpt)
                    .PresentHandler<TCoLambda>()
                        .Args({fetchedArg})
                        .Body(fetchedMember)
                        .Build()
                    .MissingValue(inputMember)
                    .Done();
            } else {
                const auto* optionalType = columnType->IsOptionalOrNull() ? columnType : ctx.MakeType<TOptionalExprType>(columnType);
                TExprBase presentValue = columnType->IsOptionalOrNull()
                    ? TExprBase(fetchedMember)
                    : TExprBase(Build<TCoJust>(ctx, pos).Input(fetchedMember).Done());

                depValue = Build<TCoIfPresent>(ctx, pos)
                    .Optional(fetchedOpt)
                    .PresentHandler<TCoLambda>()
                        .Args({fetchedArg})
                        .Body(presentValue)
                        .Build()
                    .MissingValue<TCoNothing>()
                        .OptionalType(NCommon::BuildTypeExpr(pos, *optionalType, ctx))
                        .Build()
                    .Done();
            }
        }

        mergedMembers.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(dep)
                .Value(depValue)
                .Done());
    }
    auto mergedRow = Build<TCoAsStruct>(ctx, pos).Add(mergedMembers).Done();

    TVector<TCoAtom> allColumns;
    TVector<TExprBase> allMembers;

    for (const auto& col : inputColumns) {
        if (generatedNames.contains(TString(col.Value()))) {
            continue;
        }

        allColumns.push_back(col);
        allMembers.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name(col)
                .Value<TCoMember>()
                    .Struct(leftRow)
                    .Name().Build(col.Value())
                    .Build()
                .Done());
    }

    auto [genColumnNames, genColumnMembers] = BuildGeneratedColumnMembers(generatedColumns, table, mergedRow, pos, ctx);
    for (auto& name : std::move(genColumnNames)) {
        allColumns.push_back(std::move(name));
    }
    for (auto& member : std::move(genColumnMembers)) {
        allMembers.push_back(std::move(member));
    }

    auto outputRow = Build<TCoAsStruct>(ctx, pos).Add(allMembers).Done();

    const auto writeData = [&]() -> TExprBase {
        if (dropRowsAbsentFromTable) {
            return Build<TCoFlatMap>(ctx, pos)
                .Input(joined)
                .Lambda()
                    .Args({joinArg})
                    .Body<TCoFlatMap>()
                        .Input(fetchedOpt)
                        .Lambda()
                            .Args({presentRowArg})
                            .Body<TCoJust>()
                                .Input(outputRow)
                                .Build()
                            .Build()
                        .Build()
                    .Build()
                .Done();
        }

        return Build<TCoMap>(ctx, pos)
            .Input(joined)
            .Lambda()
                .Args({joinArg})
                .Body(outputRow)
                .Build()
            .Done();
    }();

    auto columnList = Build<TCoAtomList>(ctx, pos)
        .Add(allColumns)
        .Done();

    return {writeData, columnList};
}

bool GeneratedDepsComeFromTable(TYdbOperation op) {
    return op == TYdbOperation::Upsert || op == TYdbOperation::UpdateOn;
}

bool WriteSkipsRowsAbsentFromTable(TYdbOperation op) {
    return op == TYdbOperation::UpdateOn;
}

TExprNode::TPtr AddDefaultRowDependency(const TExprNode& node, const TCoArgument& rowArg, TExprContext& ctx) {
    // Type annotation requires the dependency tail to use a single form.
    const auto dependency = node.ChildrenSize() && TCoInnerDependsOn::Match(&node.Tail())
        ? "InnerDependsOn" : "DependsOn";
    auto children = node.ChildrenList();
    children.emplace_back(ctx.NewCallable(node.Pos(), dependency, {rowArg.Ptr()}));
    return ctx.ChangeChildren(node, std::move(children));
}

TCoLambda RewriteDefaultExpressionForRowScope(const TExprNode& lambda, const TCoArgument& rowArg,
    bool (*isRowVolatile)(const TExprNode*), TExprContext& ctx)
{
    TNodeOnNodeOwnedMap clones;
    auto copy = ctx.DeepCopy(lambda, ctx, clones, /*internStrings=*/false, /*copyTypes=*/false);

    TOptimizeExprSettings settings(nullptr);
    settings.VisitChanges = true;
    TExprNode::TPtr rewritten;
    const auto status = OptimizeExpr(copy, rewritten, [&](const TExprNode::TPtr& node, TExprContext& ctx) {
        return isRowVolatile(node.Get()) ? AddDefaultRowDependency(*node, rowArg, ctx) : node;
    }, ctx, settings);
    YQL_ENSURE(status == IGraphTransformer::TStatus::Ok);
    return TCoLambda(rewritten);
}

}   // namespace

TVector<const TKikimrColumnMetadata*> CollectStoredGeneratedColumns(const TKikimrTableDescription& table) {
    TVector<const TKikimrColumnMetadata*> generatedColumns;
    for (const auto& name : table.Metadata->ColumnOrder) {
        const auto* colMeta = table.Metadata->Columns.FindPtr(name);
        if (colMeta && colMeta->IsDefaultFromExpression()
            && colMeta->DefaultExpression->IsGenerated() && colMeta->DefaultExpression->Stored)
        {
            generatedColumns.push_back(colMeta);
        }
    }
    return generatedColumns;
}

TGeneratedColumnMembers BuildGeneratedColumnMembers(const TVector<const TKikimrColumnMetadata*>& generatedColumns,
    const TKikimrTableDescription& table, const TExprBase& depRow, TPositionHandle pos, TExprContext& ctx)
{
    TGeneratedColumnMembers result;
    result.Names.reserve(generatedColumns.size());
    result.Members.reserve(generatedColumns.size());

    for (const auto* colMeta : generatedColumns) {
        YQL_ENSURE(colMeta->DefaultExpression.Defined(), "Generated column " << colMeta->Name << " has no expression metadata");
        const auto* lambda = table.DefaultExpressionLambdas.FindPtr(colMeta->Name);
        YQL_ENSURE(lambda, "Generated column " << colMeta->Name << " has no compiled expression");

        auto value = Build<TExprApplier>(ctx, pos)
            .Apply(TCoLambda(*lambda))
            .With(0, depRow)
            .Done();

        auto nameAtom = TCoAtom(ctx.NewAtom(pos, colMeta->Name));
        result.Names.push_back(nameAtom);
        result.Members.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name(nameAtom)
                .Value(value)
                .Done());
    }

    return result;
}

TCoAtomList BuildPhysicalColumnsForVirtualGeneratedColumns(
    const TCoAtomList& logicalColumns,
    const TKikimrTableDescription& table,
    TPositionHandle pos,
    TExprContext& ctx)
{
    TVector<const TKikimrColumnMetadata*> virtualColumns;
    THashSet<TStringBuf> virtualNames;

    for (const auto& column : logicalColumns) {
        const auto* metadata = table.Metadata->Columns.FindPtr(column.Value());
        if (IsVirtualGeneratedColumn(metadata)) {
            virtualColumns.push_back(metadata);
            virtualNames.insert(metadata->Name);
        }
    }

    if (virtualColumns.empty()) {
        return logicalColumns;
    }

    TVector<TCoAtom> physicalColumns;
    THashSet<TStringBuf> physicalNames;

    for (const auto& column : logicalColumns) {
        if (!virtualNames.contains(column.Value())) {
            physicalColumns.push_back(column);
            physicalNames.insert(column.Value());
        }
    }

    for (const auto* column : virtualColumns) {
        for (const auto& dependency : column->DefaultExpression->Dependencies) {
            if (physicalNames.insert(dependency).second) {
                physicalColumns.push_back(TCoAtom(ctx.NewAtom(pos, dependency)));
            }
        }
    }

    if (physicalColumns.empty()) {
        YQL_ENSURE(!table.Metadata->KeyColumnNames.empty());
        physicalColumns.push_back(TCoAtom(ctx.NewAtom(pos, table.Metadata->KeyColumnNames.front())));
    }

    return Build<TCoAtomList>(ctx, pos)
        .Add(physicalColumns)
        .Done();
}

TExprBase BuildVirtualGeneratedColumnProjection(
    const TExprBase& physicalRows,
    const TCoAtomList& logicalColumns,
    const TKikimrTableDescription& table,
    TPositionHandle pos,
    TExprContext& ctx)
{
    TVector<const TKikimrColumnMetadata*> virtualColumns;
    THashSet<TStringBuf> virtualNames;

    for (const auto& column : logicalColumns) {
        const auto* metadata = table.Metadata->Columns.FindPtr(column.Value());
        if (IsVirtualGeneratedColumn(metadata)) {
            virtualColumns.push_back(metadata);
            virtualNames.insert(metadata->Name);
        }
    }

    if (virtualColumns.empty()) {
        return physicalRows;
    }

    auto row = Build<TCoArgument>(ctx, pos)
        .Name("row")
        .Done();
    auto generated = BuildGeneratedColumnMembers(virtualColumns, table, row, pos, ctx);

    TVector<TExprBase> members;
    members.reserve(logicalColumns.Size());
    size_t generatedIndex = 0;

    for (const auto& column : logicalColumns) {
        if (virtualNames.contains(column.Value())) {
            const auto* columnType = table.GetColumnType(virtualColumns.at(generatedIndex)->Name);
            YQL_ENSURE(columnType, "Unknown virtual generated column " << column.Value());

            const auto generatedMember = generated.Members.at(generatedIndex++).Cast<TCoNameValueTuple>();
            members.push_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name(column)
                    .Value<TCoStrictCast>()
                        .Value(generatedMember.Value().Cast())
                        .Type(NCommon::BuildTypeExpr(pos, *columnType, ctx))
                        .Build()
                    .Done());
        } else {
            members.push_back(
                Build<TCoNameValueTuple>(ctx, pos)
                    .Name(column)
                    .Value<TCoMember>()
                        .Struct(row)
                        .Name(column)
                        .Build()
                    .Done());
        }
    }

    YQL_ENSURE(generatedIndex == generated.Members.size());

    return Build<TCoMap>(ctx, pos)
        .Input(physicalRows)
        .Lambda()
            .Args({row})
            .Body<TCoAsStruct>()
                .Add(members)
                .Build()
            .Build()
        .Done();
}

TExprBase BuildReadWithVirtualGeneratedColumns(
    const TCoAtomList& logicalColumns,
    const TKikimrTableDescription& table,
    TPositionHandle pos,
    TExprContext& ctx,
    const std::function<TExprBase(const TCoAtomList&)>& buildRead)
{
    const auto physicalColumns = BuildPhysicalColumnsForVirtualGeneratedColumns(logicalColumns, table, pos, ctx);
    return BuildVirtualGeneratedColumnProjection(buildRead(physicalColumns), logicalColumns, table, pos, ctx);
}

TExprBase BuildGeneratedDependencyRow(const TVector<const TKikimrColumnMetadata*>& generatedColumns,
    const TStructExprType& updateStructType, const TExprBase& updateStruct, const TExprBase& rowArg,
    const TPositionHandle pos, TExprContext& ctx)
{
    THashSet<TString> deps;
    for (const auto* colMeta : generatedColumns) {
        deps.insert(colMeta->DefaultExpression->Dependencies.begin(), colMeta->DefaultExpression->Dependencies.end());
    }

    TVector<TString> sortedDeps(deps.begin(), deps.end());
    std::ranges::sort(sortedDeps);

    TVector<TExprBase> members;
    members.reserve(sortedDeps.size());

    for (const auto& dep : sortedDeps) {
        TCoAtom depAtom(ctx.NewAtom(pos, dep));

        TExprBase valueSource = updateStructType.FindItem(dep)
            ? updateStruct
            : rowArg;

        members.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name(depAtom)
                .Value<TCoMember>()
                    .Struct(valueSource)
                    .Name(depAtom)
                    .Build()
                .Done());
    }

    return Build<TCoAsStruct>(ctx, pos).Add(members).Done();
}

TBuildWriteInputResult ExtendInputRowsWithStoredGeneratedColumns(const TKiWriteTable& write, const TExprBase& input,
    const TCoAtomList& inputColumns, const TKikimrTableDescription& table, TPositionHandle pos, TExprContext& ctx, bool generatedLookup)
{
    auto generatedColumns = CollectStoredGeneratedColumns(table);
    if (generatedColumns.empty()) {
        return { .Input=input, .Columns=inputColumns, .EmittedStreamLookup=false };
    }

    THashSet<TStringBuf> inputColumnsSet;
    for (const auto& col : inputColumns) {
        inputColumnsSet.insert(col.Value());
    }

    const auto tableOp = GetTableOp(write);
    const bool depsComeFromTable = GeneratedDepsComeFromTable(tableOp);

    THashSet<TString> generateColumnsIfInsert;
    if (tableOp == TYdbOperation::Upsert) {
        if (const auto setting = GetSetting(write.Settings().Ref(), "generate_columns_if_insert")) {
            for (const auto& column : TCoNameValueTuple(setting).Value().Cast<TCoAtomList>()) {
                generateColumnsIfInsert.insert(TString(column.Value()));
            }
        }
    }

    if (tableOp == TYdbOperation::UpdateOn) {
        TVector<const TKikimrColumnMetadata*> touched;
        touched.reserve(generatedColumns.size());

        for (const auto* colMeta : generatedColumns) {
            const auto& deps = colMeta->DefaultExpression->Dependencies;
            if (std::ranges::any_of(deps, [&](const TString& dep) { return inputColumnsSet.contains(dep); })) {
                touched.push_back(colMeta);
            }
        }

        generatedColumns.swap(touched);
        if (generatedColumns.empty()) {
            return { .Input=input, .Columns=inputColumns, .EmittedStreamLookup=false };
        }
    }

    if (generatedLookup && depsComeFromTable) {
        auto missingDeps = GetMissingStoredGeneratedDeps(generatedColumns, inputColumnsSet, generateColumnsIfInsert);
        if (!missingDeps.empty()) {
            auto [rewritten, columns] = BuildStoredGeneratedColumnsViaStreamLookup(input, inputColumns, generatedColumns,
                missingDeps, generateColumnsIfInsert, table, WriteSkipsRowsAbsentFromTable(tableOp), pos, ctx);
            return { .Input=rewritten, .Columns=columns, .EmittedStreamLookup=true };
        }
    }

    auto [rewritten, columns] = BuildStoredGeneratedColumnsInline(input, inputColumns, generatedColumns, table, pos, ctx);
    return { .Input=rewritten, .Columns=columns, .EmittedStreamLookup=false };
}

TVector<TExprBase> BuildDefaultExpressionMembers(const TCoAtomList& defaultExprColumns,
    const TKikimrTableDescription& table, const TCoArgument& rowArg, TPositionHandle pos, TExprContext& ctx)
{
    TVector<TExprBase> members;
    auto emptyRow = Build<TCoAsStruct>(ctx, pos).Done();
    for (const auto& col : defaultExprColumns) {
        const auto* colMeta = table.Metadata->Columns.FindPtr(col.Value());
        YQL_ENSURE(colMeta && colMeta->IsDefaultFromExpression(), "Column " << col.Value() << " has no DEFAULT expression");
        const auto* lambda = table.DefaultExpressionLambdas.FindPtr(col.Value());
        YQL_ENSURE(lambda, "DEFAULT expression of column " << col.Value() << " is not compiled");
        auto rowScopedLambda = RewriteDefaultExpressionForRowScope(**lambda, rowArg, &TCoRandomBase::Match, ctx);
        members.push_back(
            Build<TCoNameValueTuple>(ctx, pos)
                .Name(col)
                .Value<TExprApplier>()
                    .Apply(rowScopedLambda)
                    .With(0, emptyRow)
                    .Build()
                .Done());
    }
    return members;
}

}   // namespace NKikimr::NKqp::NOpt
