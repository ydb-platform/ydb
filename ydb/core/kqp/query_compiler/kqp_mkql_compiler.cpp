#include "kqp_mkql_compiler.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/base/fulltext.h>

#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/providers/common/mkql/yql_type_mkql.h>
#include <ydb/library/yql/providers/dq/expr_nodes/dqs_expr_nodes.h>
#include <yql/essentials/core/dq_integration/yql_dq_integration.h>
#include <ydb/library/yql/dq/comp_nodes/type_utils.h>
#include <ydb/library/yql/dq/comp_nodes/dq_hash_set_spilling.h>
#include <ydb/library/yql/dq/type_ann/dq_native_aggregation.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <type_traits>
#include <cstdlib>

namespace NKikimr::NKqp {

using namespace NYql;
using namespace NYql::NCommon;
using namespace NYql::NNodes;
using namespace NKikimr::NMiniKQL;

namespace {

bool CanSpillHashAggregateState(const TExprNode& init) {
    if (init.GetTypeAnn()->IsPersistable()) {
        return true;
    }
    for (ui32 i = 1; i < init.ChildrenSize(); ++i) {
        const TTypeAnnotationNode* type = init.Child(i)->GetTypeAnn();
        if (type->IsPersistable()) {
            continue;
        }
        if (type->GetKind() == ETypeAnnotationKind::Optional) {
            type = type->Cast<TOptionalExprType>()->GetItemType();
        }
        if (type->GetKind() != ETypeAnnotationKind::Resource || !IsDqHashSetResource(type->Cast<TResourceExprType>()->GetTag())) {
            return false;
        }
    }
    return true;
}

TVector<TKqpTableColumn> GetKqpColumns(const TKikimrTableMetadata& table, const TVector<TStringBuf>& columnNames,
    bool allowSystemColumns)
{
    TVector<TKqpTableColumn> pgmColumns;
    for (const auto& name : columnNames) {
        ui32 columnId = 0;
        ui32 columnType = 0;
        bool notNull = false;
        NScheme::TTypeInfo columnTypeInfo;

        auto columnData = table.Columns.FindPtr(name);
        if (columnData) {
            columnId = columnData->Id;
            columnType = columnData->TypeInfo.GetTypeId();
            columnTypeInfo = columnData->TypeInfo;
            notNull = columnData->NotNull;
        } else if (allowSystemColumns) {
            auto systemColumn = GetSystemColumns().find(name);
            YQL_ENSURE(systemColumn != GetSystemColumns().end());
            columnId = systemColumn->second.ColumnId;
            columnType = systemColumn->second.TypeId;
        }

        YQL_ENSURE(columnId, "Unknown column: " << name);
        pgmColumns.emplace_back(columnId, name, columnType, notNull, columnTypeInfo);
    }

    return pgmColumns;
}

TVector<TKqpTableColumn> GetKqpColumns(const TKikimrTableMetadata& table, const TCoAtomList& columns,
    bool allowSystemColumns)
{
    TVector<TStringBuf> columnNames(columns.Size());
    for (ui32 i = 0; i < columnNames.size(); ++i) {
        columnNames[i] = columns.Item(i).Value();
    }

    return GetKqpColumns(table, columnNames, allowSystemColumns);
}

TSmallVec<bool> GetSkipNullKeys(const TKqpReadTableSettings& settings, const TKikimrTableMetadata& tableMeta) {
    TSmallVec<bool> skipNullKeys(tableMeta.KeyColumnNames.size(), false);

    for (const auto& key : settings.SkipNullKeys) {
        size_t keyIndex = FindIndex(tableMeta.KeyColumnNames, key);
        YQL_ENSURE(keyIndex != NPOS);
        skipNullKeys[keyIndex] = true;
    }

    return skipNullKeys;
}

NMiniKQL::TType* CreateColumnType(const NKikimr::NScheme::TTypeInfo& typeInfo, const TKqlCompileContext& ctx) {
    auto typeId = typeInfo.GetTypeId();
    switch (typeId) {
    case NUdf::TDataType<NUdf::TDecimal>::Id: {
        const NScheme::TDecimalType& decimal = typeInfo.GetDecimalType();
        return ctx.PgmBuilder().NewDecimalType(decimal.GetPrecision(), decimal.GetScale());
    }
    case NKikimr::NScheme::NTypeIds::Pg:
        return ctx.PgmBuilder().NewPgType(NPg::PgTypeIdFromTypeDesc(typeInfo.GetPgTypeDesc()));
    default:
        return ctx.PgmBuilder().NewDataType(typeId);
    }
}

void ValidateColumnType(const TTypeAnnotationNode* type, NKikimr::NScheme::TTypeId columnTypeId) {
    YQL_ENSURE(type);
    bool isOptional;
    switch (columnTypeId) {
    case NKikimr::NScheme::NTypeIds::Pg: {
        const TPgExprType* pgType = nullptr;
        YQL_ENSURE(IsPg(type, pgType));
        break;
    }
    default: {
        const TDataExprType* dataType = nullptr;
        YQL_ENSURE(IsDataOrOptionalOfData(type, isOptional, dataType));
        auto schemeType = NUdf::GetDataTypeInfo(dataType->GetSlot()).TypeId;
        YQL_ENSURE(schemeType == columnTypeId);
        break;
    }
    }
}

void ValidateRangeBoundType(const TTupleExprType* keyTupleType, const TKikimrTableMetadata& tableMeta) {
    YQL_ENSURE(keyTupleType);
    YQL_ENSURE(keyTupleType->GetSize() == tableMeta.KeyColumnNames.size() + 1);

    for (ui32 i = 0; i < tableMeta.KeyColumnNames.size(); ++i) {
        auto columnData = tableMeta.Columns.FindPtr(tableMeta.KeyColumnNames[i]);
        YQL_ENSURE(columnData);
        auto columnDataType = columnData->TypeInfo.GetTypeId();
        YQL_ENSURE(columnDataType != 0);

        ValidateColumnType(keyTupleType->GetItems()[i]->Cast<TOptionalExprType>()->GetItemType(), columnDataType);
    }
}

void ValidateRangesType(const TTypeAnnotationNode* rangesType, const TKikimrTableMetadata& tableMeta) {
    YQL_ENSURE(rangesType);
    if (rangesType->GetKind() == ETypeAnnotationKind::Void) {
        return;
    }

    auto tupleType = rangesType->Cast<TTupleExprType>();
    YQL_ENSURE(tupleType->GetSize() == 1);

    auto rangeType = tupleType->GetItems()[0]->Cast<TListExprType>()->GetItemType()->Cast<TTupleExprType>();
    YQL_ENSURE(rangeType->GetSize() == 2);

    ValidateRangeBoundType(rangeType->GetItems()[0]->Cast<TTupleExprType>(), tableMeta);
    ValidateRangeBoundType(rangeType->GetItems()[1]->Cast<TTupleExprType>(), tableMeta);
}

TKqpKeyRange MakeKeyRange(const TKqlReadTableBase& readTable, const TKqlCompileContext& ctx,
    TMkqlBuildContext& buildCtx)
{
    const auto& fromTuple = readTable.Range().From();
    const auto& toTuple = readTable.Range().To();

    bool fromInclusive = readTable.Range().From().Maybe<TKqlKeyInc>().IsValid();
    bool toInclusive = readTable.Range().To().Maybe<TKqlKeyInc>().IsValid();

    const auto& tableMeta = ctx.GetTableMeta(readTable.Table());

    TVector<TRuntimeNode> fromValues;
    TVector<TRuntimeNode> toValues;
    for (ui32 i = 0; i < tableMeta.KeyColumnNames.size(); ++i) {
        auto keyColumn = tableMeta.KeyColumnNames[i];

        auto columnData = tableMeta.Columns.FindPtr(keyColumn);
        YQL_ENSURE(columnData);
        auto columnDataType = columnData->TypeInfo.GetTypeId();

        YQL_ENSURE(columnDataType != 0);
        auto columnType = CreateColumnType(columnData->TypeInfo, ctx);

        if (fromTuple.ArgCount() > i) {
            ValidateColumnType(fromTuple.Arg(i).Ref().GetTypeAnn(), columnDataType);
            fromValues.push_back(MkqlBuildExpr(fromTuple.Arg(i).Ref(), buildCtx));
        } else if (fromInclusive) {
            fromValues.push_back(ctx.PgmBuilder().NewEmptyOptional(
                ctx.PgmBuilder().NewOptionalType(columnType)));
        }

        if (toTuple.ArgCount() > i) {
            ValidateColumnType(toTuple.Arg(i).Ref().GetTypeAnn(), columnDataType);
            toValues.push_back(MkqlBuildExpr(toTuple.Arg(i).Ref(), buildCtx));
        } else if (!toInclusive) {
            toValues.push_back(ctx.PgmBuilder().NewEmptyOptional(
                ctx.PgmBuilder().NewOptionalType(columnType)));
        }
    }

    auto settings = TKqpReadTableSettings::Parse(readTable);

    TKqpKeyRange keyRange;
    keyRange.FromInclusive = fromInclusive;
    keyRange.ToInclusive = toInclusive;
    keyRange.FromTuple = fromValues;
    keyRange.ToTuple = toValues;
    keyRange.SkipNullKeys = GetSkipNullKeys(settings, tableMeta);
    if (settings.ItemsLimit) {
        keyRange.ItemsLimit = MkqlBuildExpr(*settings.ItemsLimit, buildCtx);
    }
    keyRange.Reverse = settings.IsReverse();

    return keyRange;
}

TKqpKeyRanges MakeComputedKeyRanges(const TKqlReadTableRangesBase& readTable, const TKqlCompileContext& ctx,
    TMkqlBuildContext& buildCtx)
{
    auto settings = TKqpReadTableSettings::Parse(readTable);

    TKqpKeyRanges ranges = {
        .Ranges = MkqlBuildExpr(readTable.Ranges().Ref(), buildCtx),
        .ItemsLimit = settings.ItemsLimit ? MkqlBuildExpr(*settings.ItemsLimit, buildCtx) : ctx.PgmBuilder().NewNull(),
        .Reverse = settings.IsReverse(),
    };

    return ranges;
}

// The runtime takes a mark join as a LeftSemi join with the Mark setting.
struct THashJoinKind {
    NMiniKQL::EJoinKind Kind;
    bool Mark = false;
};

THashJoinKind ParseHashJoinKind(const TExprNode& joinKindNode) {
    YQL_ENSURE(joinKindNode.IsAtom(), "Join kind should be atom");
    const auto joinKindStr = joinKindNode.Content();
    if (joinKindStr == "Inner") {
        return {NMiniKQL::EJoinKind::Inner};
    } else if (joinKindStr == "Left") {
        return {NMiniKQL::EJoinKind::Left};
    } else if (joinKindStr == "Full") {
        return {NMiniKQL::EJoinKind::Full};
    } else if (joinKindStr == "LeftSemi") {
        return {NMiniKQL::EJoinKind::LeftSemi};
    } else if (joinKindStr == "LeftOnly") {
        return {NMiniKQL::EJoinKind::LeftOnly};
    } else if (joinKindStr == "Cross") {
        return {NMiniKQL::EJoinKind::Cross};
    } else if (joinKindStr == NMiniKQL::MarkJoinKindName) {
        return {NMiniKQL::EJoinKind::LeftSemi, /*mark=*/true};
    }
    YQL_ENSURE(false, "Unsupported join kind: " << joinKindStr);
}

TVector<ui32> ExtractJoinColumnIndices(const TExprNode& tupleNode) {
    YQL_ENSURE(tupleNode.IsList(), "Expected tuple of atoms");
    TVector<ui32> indices;
    for (const auto& child : tupleNode.Children()) {
        YQL_ENSURE(child->IsAtom(), "Expected atom in key columns");
        indices.push_back(FromString<ui32>(child->Content()));
    }
    return indices;
}

ui32 ParseHashJoinKeyIndex(const TExprNode& value, TStringBuf name, size_t keyCount) {
    YQL_ENSURE(value.IsCallable("Uint32"), "Setting " << name << " value must be Uint32");
    const ui32 keyIndex = FromString<ui32>(value.Head().Content());
    YQL_ENSURE(keyIndex < keyCount, "Setting " << name << " key index is out of range");
    return keyIndex;
}

NMiniKQL::TBlockHashJoinSettings ParseHashJoinSettings(const TExprNode& settingsNode, size_t keyCount) {
    NMiniKQL::TBlockHashJoinSettings settings;
    for (const auto& setting : settingsNode.Children()) {
        const auto name = setting->Child(0)->Content();
        if (name == "BuildSide") {
            if (setting->Child(1)->Content() == "Left") {
                settings.BuildSide = NMiniKQL::EBuildSide::Left;
            }
        } else if (name == "LeftAny") {
            NMiniKQL::AddAnyJoinSide(settings.Any, NMiniKQL::EAnyJoinSettings::Left);
        } else if (name == "RightAny") {
            NMiniKQL::AddAnyJoinSide(settings.Any, NMiniKQL::EAnyJoinSettings::Right);
        } else if (name == NMiniKQL::EqualNullsSettingName) {
            settings.EqualNullsKeys.push_back(ParseHashJoinKeyIndex(*setting->Child(1), name, keyCount));
        } else if (name == NMiniKQL::MarkKeysSettingName) {
            settings.MarkKeys.push_back(ParseHashJoinKeyIndex(*setting->Child(1), name, keyCount));
        }
    }
    return settings;
}

TGraceJoinRenames MakeHashJoinRenames(int leftWidth, int rightWidth, const THashJoinKind& joinKind) {
    TDqUserRenames renames{};
    for (int index = 0; index < leftWidth; ++index) {
        renames.emplace_back(index, EJoinSide::kLeft);
    }
    if (joinKind.Mark) {
        // The only right column of a mark join is the mark.
        renames.emplace_back(0, EJoinSide::kRight);
    } else if (joinKind.Kind != NMiniKQL::EJoinKind::LeftSemi && joinKind.Kind != NMiniKQL::EJoinKind::LeftOnly) {
        for (int index = 0; index < rightWidth; ++index) {
            renames.emplace_back(index, EJoinSide::kRight);
        }
    }
    return TGraceJoinRenames::FromDq(renames);
}

template <typename TJoinCore>
TRuntimeNode CompileHashJoinCore(const TExprNode& node, TMkqlBuildContext& buildCtx, NMiniKQL::TDqProgramBuilder& pgmBuilder) {
    constexpr bool isBlock = std::is_same_v<TJoinCore, TDqBlockHashJoinCore>;

    const TJoinCore join(&node);
    const auto leftInput = MkqlBuildExpr(join.LeftInput().Ref(), buildCtx);
    const auto rightInput = MkqlBuildExpr(join.RightInput().Ref(), buildCtx);

    const auto joinKind = ParseHashJoinKind(join.JoinKind().Ref());
    const auto leftKeyColumns = ExtractJoinColumnIndices(join.LeftKeyColumns().Ref());
    const auto rightKeyColumns = ExtractJoinColumnIndices(join.RightKeyColumns().Ref());

    TStringStream errorStream;
    const auto returnType = NCommon::BuildType(*node.GetTypeAnn(), pgmBuilder, errorStream);
    YQL_ENSURE(returnType, "Failed to build return type: " << errorStream.Str());

    const auto leftCols = GetWideComponentsCount(leftInput.GetStaticType()) - isBlock;
    const auto rightCols = GetWideComponentsCount(rightInput.GetStaticType()) - isBlock;
    const auto renames = MakeHashJoinRenames(leftCols, rightCols, joinKind);
    auto settings = ParseHashJoinSettings(join.Settings().Ref(), leftKeyColumns.size());
    settings.Mark = joinKind.Mark;

    const auto filterAt = [&node](ui32 index) -> const TExprNode* {
        if (node.ChildrenSize() <= index || TCoLambda(node.Child(index)).Body().Maybe<TCoVoid>()) {
            return nullptr;
        }
        return node.Child(index);
    };
    const auto* leftLambda = filterAt(TJoinCore::idx_LeftFilter);
    const auto* rightLambda = filterAt(TJoinCore::idx_RightFilter);
    const auto* commonLambda = filterAt(TJoinCore::idx_CommonFilter);

    const auto isBlockLambda = [](const TExprNode* lambda, size_t scalarArgs) {
        return isBlock && lambda && lambda->Head().ChildrenSize() == scalarArgs + 1;
    };
    const bool hasBlockFilter =
        isBlockLambda(leftLambda, leftCols) ||
        isBlockLambda(rightLambda, rightCols) ||
        isBlockLambda(commonLambda, leftCols + rightCols);
    if (hasBlockFilter) {
        YQL_ENSURE(!leftLambda || isBlockLambda(leftLambda, leftCols), "Mixed scalar and block join filters");
        YQL_ENSURE(!rightLambda || isBlockLambda(rightLambda, rightCols), "Mixed scalar and block join filters");
        YQL_ENSURE(!commonLambda || isBlockLambda(commonLambda, leftCols + rightCols), "Mixed scalar and block join filters");
    }

    NMiniKQL::TDqProgramBuilder::TJoinFilterLambda leftFilter;
    if (leftLambda) {
        leftFilter = [leftLambda, &buildCtx](TRuntimeNode::TList leftInputs) {
            return MkqlBuildLambda(*leftLambda, buildCtx, leftInputs);
        };
    }
    NMiniKQL::TDqProgramBuilder::TJoinFilterLambda rightFilter;
    if (rightLambda) {
        rightFilter = [rightLambda, &buildCtx](TRuntimeNode::TList rightInputs) {
            return MkqlBuildLambda(*rightLambda, buildCtx, rightInputs);
        };
    }
    NMiniKQL::TDqProgramBuilder::TJoinCommonFilterLambda commonFilter;
    if (commonLambda) {
        commonFilter = [commonLambda, &buildCtx](TRuntimeNode::TList leftInputs, TRuntimeNode::TList rightInputs) {
            leftInputs.insert(leftInputs.end(), rightInputs.begin(), rightInputs.end());
            return MkqlBuildLambda(*commonLambda, buildCtx, leftInputs);
        };
    }

    if constexpr (isBlock) {
        return pgmBuilder.DqBlockHashJoin(leftInput, rightInput, joinKind.Kind, leftKeyColumns, rightKeyColumns,
            renames.Left, renames.Right, returnType, settings, leftFilter, rightFilter, commonFilter, hasBlockFilter);
    } else {
        return pgmBuilder.DqScalarHashJoin(leftInput, rightInput, joinKind.Kind, leftKeyColumns, rightKeyColumns,
            renames.Left, renames.Right, returnType, settings, leftFilter, rightFilter, commonFilter);
    }
}

} // anonymous namespace

const TKikimrTableMetadata& TKqlCompileContext::GetTableMeta(const TKqpTable& table) const {
    auto& tableData = TablesData_->ExistingTable(Cluster_, table.Path());
    YQL_ENSURE(tableData.Metadata);
    auto& meta = *tableData.Metadata;
    YQL_ENSURE(meta.PathId.ToString() == table.PathId().Value());
    YQL_ENSURE(meta.SysView == table.SysView().Value());
    YQL_ENSURE(meta.SchemaVersion == FromString<ui64>(table.Version()));
    return meta;
}

TTableId TKqlCompileContext::GetScanTableId(const TKqpTable& table) const {
    // The scan callable reads its task's input by callable ID. The physical stage
    // routes the scan. Preserve the legacy tuple ABI without baking a bound table into bytecode.
    return TablesData_->IsBoundPath(table.Path()) ? TTableId{} : MakeTableId(table);
}

TIntrusivePtr<IMkqlCallableCompiler> CreateKqlCompiler(const TKqlCompileContext& ctx, TTypeAnnotationContext& typesCtx) {
    auto compiler = MakeIntrusive<NCommon::TMkqlCommonCallableCompiler>();

    compiler->AddCallable({TDqSourceWideWrap::CallableName(), TDqSourceWideBlockWrap::CallableName(), TDqReadWideWrap::CallableName(), TDqReadBlockWideWrap::CallableName()},
        [](const TExprNode& node, NCommon::TMkqlBuildContext&) {
            YQL_ENSURE(false, "Unsupported reader: " << node.Head().Content());
            return TRuntimeNode();
        });

    for (auto* dqIntegration : GetUniqueIntegrations(typesCtx)) {
        dqIntegration->RegisterMkqlCompiler(*compiler);
    }

    compiler->AddCallable(TKqpWideReadTable::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            TKqpWideReadTable readTable(&node);

            const auto& tableMeta = ctx.GetTableMeta(readTable.Table());
            auto keyRange = MakeKeyRange(readTable, ctx, buildCtx);

            auto result = ctx.PgmBuilder().KqpWideReadTable(ctx.GetScanTableId(readTable.Table()), keyRange,
                GetKqpColumns(tableMeta, readTable.Columns(), true));

            return result;
        });

    compiler->AddCallable(TKqpWideReadTableRanges::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            TKqpWideReadTableRanges readTableRanges(&node);

            const auto& tableMeta = ctx.GetTableMeta(readTableRanges.Table());
            ValidateRangesType(readTableRanges.Ranges().Ref().GetTypeAnn(), tableMeta);

            TKqpKeyRanges ranges = MakeComputedKeyRanges(readTableRanges, ctx, buildCtx);

            return ctx.PgmBuilder().KqpWideReadTableRanges(
                ctx.GetScanTableId(readTableRanges.Table()),
                ranges,
                GetKqpColumns(tableMeta, readTableRanges.Columns(), true),
                nullptr
            );
        });

    // TODO: Rewrite to DqSource https://st.yandex-team.ru/KIKIMR-17161
    compiler->AddCallable(TKqpWideReadOlapTableRanges::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            TKqpWideReadOlapTableRanges readTable(&node);

            const auto& tableMeta = ctx.GetTableMeta(readTable.Table());
            ValidateRangesType(readTable.Ranges().Ref().GetTypeAnn(), tableMeta);

            TKqpKeyRanges ranges = MakeComputedKeyRanges(readTable, ctx, buildCtx);

            // Return type depends on the process program, so it is built explicitly.
            TStringStream errorStream;
            auto returnType = NCommon::BuildType(*readTable.Ref().GetTypeAnn(), ctx.PgmBuilder(), errorStream);
            YQL_ENSURE(returnType, "Failed to build type: " << errorStream.Str());

            // Process program for OLAP read is not present in MKQL, it is passed in range description
            // in physical plan directly to executer. Read callables in MKQL only used to associate
            // input stream of the graph with the external scans, so it doesn't make much sense to pass
            // the process program through callable.
            // We anyway move to explicit sources as external nodes in KQP program, so all the information
            // about read settings will be passed in a side channel, not the program.
            auto result = ctx.PgmBuilder().KqpWideReadTableRanges(
                ctx.GetScanTableId(readTable.Table()),
                ranges,
                GetKqpColumns(tableMeta, readTable.Columns(), true),
                returnType
            );

            return result;
        });

    // TODO: Rewrite to DqSource https://st.yandex-team.ru/KIKIMR-17161
    compiler->AddCallable(TKqpBlockReadOlapTableRanges::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            TKqpBlockReadOlapTableRanges readTable(&node);

            const auto& tableMeta = ctx.GetTableMeta(readTable.Table());
            ValidateRangesType(readTable.Ranges().Ref().GetTypeAnn(), tableMeta);

            TKqpKeyRanges ranges = MakeComputedKeyRanges(readTable, ctx, buildCtx);

            // Return type depends on the process program, so it is built explicitly.
            TStringStream errorStream;
            auto returnType = NCommon::BuildType(*readTable.Ref().GetTypeAnn(), ctx.PgmBuilder(), errorStream);
            YQL_ENSURE(returnType, "Failed to build type: " << errorStream.Str());

            // Process program for OLAP read is not present in MKQL, it is passed in range description
            // in physical plan directly to executer. Read callables in MKQL only used to associate
            // input stream of the graph with the external scans, so it doesn't make much sense to pass
            // the process program through callable.
            // We anyway move to explicit sources as external nodes in KQP program, so all the information
            // about read settings will be passed in a side channel, not the program.
            auto result = ctx.PgmBuilder().KqpBlockReadTableRanges(
                ctx.GetScanTableId(readTable.Table()),
                ranges,
                GetKqpColumns(tableMeta, readTable.Columns(), true),
                returnType
            );

            return result;
        });

    compiler->AddCallable(TKqpEnsure::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            TKqpEnsure ensure(&node);

            const auto value = MkqlBuildExpr(ensure.Value().Ref(), buildCtx);
            const auto predicate = MkqlBuildExpr(ensure.Predicate().Ref(), buildCtx);
            const auto issueCode = buildCtx.ProgramBuilder.NewDataLiteral<ui32>(FromString(ensure.IssueCode().Value()));
            const auto message = MkqlBuildExpr(ensure.Message().Ref(), buildCtx);

            return ctx.PgmBuilder().KqpEnsure(value, predicate, issueCode, message);
        });

    compiler->AddCallable(TKqpIndexLookupJoin::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            TKqpIndexLookupJoin indexLookupJoin(&node);

            const TString joinType(indexLookupJoin.JoinType().Value());
            const TString leftLabel(indexLookupJoin.LeftLabel().Value());
            const TString rightLabel(indexLookupJoin.RightLabel().Value());

            auto input = MkqlBuildExpr(indexLookupJoin.Input().Ref(), buildCtx);

            return ctx.PgmBuilder().KqpIndexLookupJoin(input, joinType, leftLabel, rightLabel,
                ctx.StreamLookupJoinCookieVersion());
        });

    compiler->AddCallable(TDqBlockHashJoinCore::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            return CompileHashJoinCore<TDqBlockHashJoinCore>(node, buildCtx, ctx.PgmBuilder());
        });

    compiler->AddCallable(TDqScalarHashJoinCore::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            return CompileHashJoinCore<TDqScalarHashJoinCore>(node, buildCtx, ctx.PgmBuilder());
        });

    compiler->AddCallable(TDqPhyHashCombine::CallableName(), [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
        TDqPhyHashCombine hc(&node);
        TDqNativeAggregationParams native;
        TString metadataError;
        YQL_ENSURE(NDq::ParseNativeAggregationMetadata(node, native, metadataError), "" << metadataError);
        native = NDq::FilterNativeAggregations(node, native);
        const auto flow = MkqlBuildExpr(*node.Child(0U), buildCtx);
        i64 memLimit = 0LL;
        const bool isAggregate = !TryFromString<i64>(node.Child(1U)->Content(), memLimit);
        memLimit = std::abs(memLimit);
        const auto keyExtractor = [&](TRuntimeNode::TList items) {
            return MkqlBuildWideLambda(*node.Child(2U), buildCtx, items);
        };
        const auto init = [&](TRuntimeNode::TList keys, TRuntimeNode::TList items) {
            keys.insert(keys.cend(), items.cbegin(), items.cend());
            return MkqlBuildWideLambda(*node.Child(3U), buildCtx, keys);
        };
        const auto update = [&](TRuntimeNode::TList keys, TRuntimeNode::TList items, TRuntimeNode::TList state) {
            keys.insert(keys.cend(), items.cbegin(), items.cend());
            keys.insert(keys.cend(), state.cbegin(), state.cend());
            return MkqlBuildWideLambda(*node.Child(4U), buildCtx, keys);
        };
        const auto finish = [&](TRuntimeNode::TList keys, TRuntimeNode::TList state) {
            keys.insert(keys.cend(), state.cbegin(), state.cend());
            return MkqlBuildWideLambda(*node.Child(5U), buildCtx, keys);
        };
        if (isAggregate) {
            return ctx.PgmBuilder().DqHashAggregate(flow, CanSpillHashAggregateState(*node.Child(3U)), keyExtractor, init, update, finish, native);
        } else {
            return ctx.PgmBuilder().DqHashCombine(flow, memLimit, keyExtractor, init, update, finish, native);
        }
    });

    compiler->AddCallable(TDqPhyWatermarkGenerator::CallableName(), [kqpCtx = std::ref(ctx)](const TExprNode& node, TMkqlBuildContext& ctx) {
        auto& pgmBuilder = kqpCtx.get().PgmBuilder();

        TDqPhyWatermarkGenerator wg(&node);

        const auto input = MkqlBuildExpr(*wg.Input().Raw(), ctx);

        const auto watermarkExtractor = [&](TRuntimeNode item) {
            return MkqlBuildLambda(*wg.WatermarkExtractor().Raw(), ctx, {item});
        };

        const auto partitionKeyExtractor = [&](TRuntimeNode item) {
            return MkqlBuildLambda(*wg.PartitionKeyExtractor().Raw(), ctx, {item});
        };

        const auto writeTimeExtractor = [&](TRuntimeNode item) {
            return MkqlBuildLambda(*wg.WriteTimeExtractor().Raw(), ctx, {item});
        };

        std::vector<std::pair<std::string, std::string>> watermarkSettings;
        watermarkSettings.reserve(wg.WatermarkSettings().Size());
        for (const auto& nameValue : wg.WatermarkSettings()) {
            if (std::string_view name  = nameValue.Name().Value();
                "FederatedClusters" == name) {
                const auto valueList = nameValue.Value().Cast<TCoAtomList>();

                TStringBuilder valueBuilder;
                for (bool first = true; const auto& value : valueList) {
                    if (!std::exchange(first, false)) {
                        valueBuilder << ',';
                    }
                    valueBuilder << value.Value();
                }
                const TString value = valueBuilder;

                watermarkSettings.emplace_back(name, value);
            } else {
                std::string_view value = nameValue.Value().Cast<TCoAtom>().Value();
                watermarkSettings.emplace_back(name, value);
            }
        }

        const auto partitionKeys = pgmBuilder.NewVoid();

        return pgmBuilder.DqWatermarkGenerator(input, watermarkExtractor, partitionKeyExtractor, writeTimeExtractor, watermarkSettings, partitionKeys);
    });

    compiler->AddCallable(TKqpFulltextOptionsError::CallableName(), [](const TExprNode& node, TMkqlBuildContext& ctx) {
        TCallableBuilder call(ctx.ProgramBuilder.GetTypeEnvironment(), node.Content(), ctx.BuildType(node, *node.GetTypeAnn()));
        for (const auto& child : node.Children()) {
            call.Add(MkqlBuildExpr(*child, ctx));
        }
        return TRuntimeNode(call.Build(), false);
    });

    compiler->AddCallable("FulltextAnalyze",
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            YQL_ENSURE(node.ChildrenSize() == 3 || node.ChildrenSize() == 5,
                "FulltextAnalyze should have 3 or 5 arguments");

            auto textArg = MkqlBuildExpr(*node.Child(0), buildCtx);
            auto settingsArg = MkqlBuildExpr(*node.Child(1), buildCtx);

            auto modeNode = node.Child(2);
            YQL_ENSURE(modeNode->IsAtom(), "FulltextAnalyze mode should be an atom");
            ui32 modeValue = FromString<ui32>(modeNode->Content());
            auto modeArg = ctx.PgmBuilder().NewDataLiteral<ui32>(modeValue);

            if (node.ChildrenSize() == 5) {
                YQL_ENSURE(node.Child(3)->IsAtom(), "FulltextAnalyze pattern mode should be an atom");
                auto patternModeArg = ctx.PgmBuilder().NewDataLiteral<NUdf::EDataSlot::String>(node.Child(3)->Content());
                auto escapeArg = MkqlBuildExpr(*node.Child(4), buildCtx);
                return ctx.PgmBuilder().FulltextAnalyze(textArg, settingsArg, modeArg, patternModeArg, escapeArg);
            }
            return ctx.PgmBuilder().FulltextAnalyze(textArg, settingsArg, modeArg);
        });

    compiler->AddCallable("KqpStreamEnumerate",
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            YQL_ENSURE(node.ChildrenSize() == 1, "KqpStreamEnumerate should have 1 argument");
            auto input = MkqlBuildExpr(*node.Child(0), buildCtx);
            return ctx.PgmBuilder().KqpStreamEnumerate(input);
        });

    compiler->AddCallable(TKqpStreamingAggregation::CallableName(),
        [&ctx](const TExprNode& node, TMkqlBuildContext& buildCtx) {
            YQL_ENSURE(node.ChildrenSize() == 4, "KqpStreamingAggregation expects 4 args: input, keys, handlers, settings");

            auto inputFlow = MkqlBuildExpr(*node.Child(TKqpStreamingAggregation::idx_Input), buildCtx);
            const auto* keysList = node.Child(TKqpStreamingAggregation::idx_Keys);
            const auto* handlersList = node.Child(TKqpStreamingAggregation::idx_Handlers);
            const auto* settingsList = node.Child(TKqpStreamingAggregation::idx_Settings);

            TString stateTablePath;
            TRuntimeNode outputStateTable;
            for (const auto& setting : settingsList->Children()) {
                if (setting->ChildrenSize() >= 1 && setting->Child(0)->IsAtom() && setting->Child(0)->Content() == "state_table_path") {
                    if (setting->ChildrenSize() >= 2 && setting->Child(1)->IsAtom()) {
                        stateTablePath = TString(setting->Child(1)->Content());
                    }
                } else if (setting->Head().Content() == "output_state_table") {
                    const auto& binding = setting->Tail();
                    TVector<std::pair<std::string_view, TRuntimeNode>> columns;
                    for (const auto& pair : binding.Tail().Children()) {
                        columns.emplace_back(pair->Head().Content(), ctx.PgmBuilder().NewDataLiteral<NUdf::EDataSlot::String>(pair->Tail().Content()));
                    }
                    outputStateTable = ctx.PgmBuilder().NewTuple({
                        ctx.PgmBuilder().NewDataLiteral<NUdf::EDataSlot::String>(binding.Head().Content()),
                        ctx.PgmBuilder().NewStruct(columns)
                    });
                }
            }

            YQL_ENSURE(stateTablePath.empty() || !outputStateTable.GetNode(), "Explicit and output state tables cannot be used together");
            const auto stateTablePathArg = outputStateTable.GetNode()
                ? outputStateTable
                : ctx.PgmBuilder().NewDataLiteral<NUdf::EDataSlot::String>(stateTablePath);

            const auto stateName = [](const TExprNode& handler) {
                const auto& names = handler.Head();
                return names.IsAtom() ? names.Content() : names.Head().Content();
            };

            auto keyExtractor = [&](TRuntimeNode item) -> TRuntimeNode {
                TVector<std::pair<std::string_view, TRuntimeNode>> members;
                members.reserve(keysList->ChildrenSize());
                for (const auto& keyAtom : keysList->Children()) {
                    members.emplace_back(keyAtom->Content(), ctx.PgmBuilder().Member(item, keyAtom->Content()));
                }
                return ctx.PgmBuilder().NewStruct(members);
            };

            const auto projectItem = [&](TRuntimeNode item, const TExprNode& trait) {
                const auto* const rowType = trait.Child(TCoAggregationTraits::idx_ItemType)->GetTypeAnn()
                    ->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
                if (IsSameAnnotation(*rowType, GetSeqItemType(*node.Head().GetTypeAnn()))) {
                    return item;
                }

                // A handler can use the whole argument as state, so extra input columns must not leak into it.
                TVector<std::pair<std::string_view, TRuntimeNode>> members;
                members.reserve(rowType->GetSize());
                for (const auto* member : rowType->GetItems()) {
                    members.emplace_back(member->GetName(), ctx.PgmBuilder().Member(item, member->GetName()));
                }
                return ctx.PgmBuilder().NewStruct(members);
            };

            auto initLambda = [&](TRuntimeNode item) -> TRuntimeNode {
                TVector<std::pair<std::string_view, TRuntimeNode>> members;
                members.reserve(handlersList->ChildrenSize());
                for (ui32 i = 0; i < handlersList->ChildrenSize(); ++i) {
                    const auto* handler = handlersList->Child(i);
                    const auto& trait = *handler->Child(1);
                    const auto& init = *trait.Child(TCoAggregationTraits::idx_InitHandler);
                    TRuntimeNode::TList args = {projectItem(item, trait)};
                    if (init.Head().ChildrenSize() == 2) {
                        args.push_back(ctx.PgmBuilder().NewDataLiteral<ui32>(i));
                    }
                    auto initCall = MkqlBuildLambda(init, buildCtx, args);
                    members.emplace_back(stateName(*handler), initCall);
                }
                return ctx.PgmBuilder().NewStruct(members);
            };

            auto updateLambda = [&](TRuntimeNode state, TRuntimeNode item) -> TRuntimeNode {
                TVector<std::pair<std::string_view, TRuntimeNode>> members;
                members.reserve(handlersList->ChildrenSize());
                for (ui32 i = 0; i < handlersList->ChildrenSize(); ++i) {
                    const auto* handler = handlersList->Child(i);
                    const auto colName = stateName(*handler);
                    const auto& trait = *handler->Child(1);
                    auto prev = ctx.PgmBuilder().Member(state, colName);
                    const auto& update = *trait.Child(TCoAggregationTraits::idx_UpdateHandler);
                    TRuntimeNode::TList args = {projectItem(item, trait), prev};
                    if (update.Head().ChildrenSize() == 3) {
                        args.push_back(ctx.PgmBuilder().NewDataLiteral<ui32>(i));
                    }
                    auto updateCall = MkqlBuildLambda(update, buildCtx, args);
                    members.emplace_back(colName, updateCall);
                }
                return ctx.PgmBuilder().NewStruct(members);
            };

            auto finishLambda = [&](TRuntimeNode key, TRuntimeNode state) -> TRuntimeNode {
                const auto* resultType = GetSeqItemType(*node.GetTypeAnn()).Cast<TStructExprType>();
                TVector<std::pair<std::string_view, TRuntimeNode>> members;
                members.reserve(resultType->GetSize());
                for (const auto& keyAtom : keysList->Children()) {
                    if (resultType->FindItemType(keyAtom->Content())) {
                        members.emplace_back(keyAtom->Content(), ctx.PgmBuilder().Member(key, keyAtom->Content()));
                    }
                }

                TRuntimeNode::TList finishes;
                for (const auto& handler : handlersList->Children()) {
                    const auto& names = handler->Head();
                    const auto& trait = *handler->Child(TCoAggregateTuple::idx_Trait);
                    const auto& finish = *trait.Child(TCoAggregationTraits::idx_FinishHandler);
                    auto value = MkqlBuildLambda(finish, buildCtx, {ctx.PgmBuilder().Member(state, stateName(*handler))});
                    const TTypeAnnotationNode* finishType = finish.GetTypeAnn();
                    bool used = false;

                    if (names.IsAtom()) {
                        if (resultType->FindItemType(names.Content())) {
                            if (!keysList->ChildrenSize()) {
                                const auto& defaultValue = *trait.Child(TCoAggregationTraits::idx_DefVal);
                                if (!defaultValue.IsCallable("Null")) {
                                    value = ctx.PgmBuilder().Coalesce(value, MkqlBuildExpr(defaultValue, buildCtx));
                                } else if (!finishType->IsOptionalOrNull()) {
                                    value = ctx.PgmBuilder().NewOptional(value);
                                }
                            }
                            members.emplace_back(names.Content(), value);
                            used = true;
                        }
                    } else {
                        const bool optional = finishType->GetKind() == ETypeAnnotationKind::Optional;
                        const auto* tupleType = (optional ? finishType->Cast<TOptionalExprType>()->GetItemType() : finishType)->Cast<TTupleExprType>();
                        for (TExprNode::TListType::size_type i = 0; i < names.ChildrenSize(); ++i) {
                            const auto name = names.Child(i)->Content();
                            if (resultType->FindItemType(name)) {
                                auto element = ctx.PgmBuilder().Nth(value, i);
                                if (!keysList->ChildrenSize() && !optional && !tupleType->GetItems()[i]->IsOptionalOrNull()) {
                                    element = ctx.PgmBuilder().NewOptional(element);
                                }
                                members.emplace_back(name, element);
                                used = true;
                            }
                        }
                    }

                    if (!used && finish.HasSideEffects()) {
                        finishes.push_back(value);
                    }
                }

                auto result = ctx.PgmBuilder().NewStruct(members);
                if (finishes.empty()) {
                    return result;
                }

                finishes.push_back(result);
                return ctx.PgmBuilder().Seq(finishes, result.GetStaticType());
            };

            const auto stateLambda = [&](ui32 handlerIndex) {
                return [&, handlerIndex](TRuntimeNode state) {
                    TVector<std::pair<std::string_view, TRuntimeNode>> members;
                    members.reserve(handlersList->ChildrenSize());
                    for (const auto& handler : handlersList->Children()) {
                        const auto name = stateName(*handler);
                        const auto& trait = *handler->Child(TCoAggregateTuple::idx_Trait);
                        members.emplace_back(name, MkqlBuildLambda(*trait.Child(handlerIndex), buildCtx,
                            {ctx.PgmBuilder().Member(state, name)}));
                    }
                    return ctx.PgmBuilder().NewStruct(members);
                };
            };

            TProgramBuilder::TBinaryLambda mergeLambda;
            if (outputStateTable.GetNode()) {
                mergeLambda = [&](TRuntimeNode state, TRuntimeNode other) {
                    TVector<std::pair<std::string_view, TRuntimeNode>> members;
                    members.reserve(handlersList->ChildrenSize());
                    for (const auto& handler : handlersList->Children()) {
                        const auto name = stateName(*handler);
                        const auto& trait = *handler->Child(TCoAggregateTuple::idx_Trait);
                        members.emplace_back(name, MkqlBuildLambda(*trait.Child(TCoAggregationTraits::idx_MergeHandler), buildCtx, {
                            ctx.PgmBuilder().Member(state, name),
                            ctx.PgmBuilder().Member(other, name),
                        }));
                    }
                    return ctx.PgmBuilder().NewStruct(members);
                };
            }

            return ctx.PgmBuilder().KqpStreamingAggregation(inputFlow, keyExtractor, initLambda, updateLambda, finishLambda,
                stateTablePathArg, stateLambda(TCoAggregationTraits::idx_SaveHandler), stateLambda(TCoAggregationTraits::idx_LoadHandler), mergeLambda);
        });

    return compiler;
}

} // namespace NKikimr::NKqp
