#include "frontend.h"

#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/host/kqp_transform.h>
#include <ydb/core/kqp/host/new_parser/kqp_new_parser.h>
#include <ydb/core/kqp/host/new_parser/rbo/kqp_rbo_lowering.h>
#include <ydb/core/kqp/opt/kqp_opt.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_snapshot.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_transformer.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>

#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/time_provider.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <algorithm>
#include <ctime>

namespace NKikimr::NKqp {

struct TPlanSnapshotBenchAccess {
    static ui64 Optimize(TKqpNewRBOTransformer& transformer, TExprContext& ctx, bool snapshot,
                         const std::function<void(TOpRoot&, TRBOContext&)>& verify) {
        if (snapshot) {
            Y_ENSURE(transformer.TryRestoreSnapshot(ctx), "KQP rejected pre-CBO snapshot");
        }
        auto& roots = transformer.Roots;
        Y_ENSURE(roots.size() == 1, "Expected one SELECT");
        TRBOContext rbo(transformer.KqpCtx, ctx, transformer.TypeCtx, *transformer.RBOTypeAnnTransformer.Get(),
            transformer.FuncRegistry);

        // Optimize continues into physical planning on a normal callback return.
        struct TCheckpointReached {};
        ui64 finished = 0;
        auto checkpoint = [&](size_t index, TOpRoot&) -> TIntrusivePtr<TOpRoot> {
            if (snapshot) {
                transformer.TypeCtx.BlockEngineMode = transformer.RestoredBlockEngineModes.at(index);
            }
            finished = NBench::NowNs();
            throw TCheckpointReached{};
        };
        try {
            transformer.RBO.Optimize(roots, rbo, checkpoint, snapshot);
        } catch (const TCheckpointReached&) {
            verify(*roots.front(), rbo);
            return finished;
        }
        ythrow yexception() << "Optimizer missed pre-CBO checkpoint";
    }

    static void SetRoot(TKqpNewRBOTransformer& transformer, TIntrusivePtr<TOpRoot> root) {
        root->ComputeParents();
        transformer.Roots.push_back(std::move(root));
    }
};

namespace NBench {

ui64 NowNs() {
    timespec ts;
    Y_ENSURE(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) == 0);
    return ui64(ts.tv_sec) * 1000000000 + ts.tv_nsec;
}

namespace {

const TString Cluster = "bench";
const THashMap<TString, TString> OptimizerPragmas = {
    {"costbasedoptimizationlevel", "4"},
    {"enablelookupjoinpointprefixes", "true"},
    {"optorderedindexlookupstream", "true"},
    {"optdisableautoindexselection", "false"},
    {"enableautoindexselectionforindexlookupjoin", "true"},
    {"optshuffleelimination", "false"},
};

TIntrusivePtr<TKikimrConfiguration> MakeConfig() {
    auto config = MakeIntrusive<TKikimrConfiguration>();
    config->SetEnableNewRBO(true);
    config->FeatureFlags.SetEnableColumnStatistics(false);
    config->DisableBlockExecution = true;
    for (const auto& [name, value] : OptimizerPragmas) {
        Y_ENSURE(config->Dispatch(NYql::NCommon::ALL_CLUSTERS, name, value,
            NYql::NCommon::ISettingDispatcher::EStage::STATIC, NYql::NCommon::GetDefaultErrorCallback()));
    }
    return config;
}

// Both the name resolver and the RBO type annotator see the same warm schema.
struct TCatalog {
    TExprContext SchemaContext;
    TIntrusivePtr<TKikimrTablesData> Tables = MakeIntrusive<TKikimrTablesData>();
    THashMap<TString, NNewYql::TTableMetadataPtr> Metadata;
    TString Database;

    explicit TCatalog(bool warehouse)
        : Database(warehouse ? "/Root" : "/local")
    {
        if (warehouse) {
            Add("/Root/test/tpcc/warehouse", 1, {
                {"W_ID", 1, "Int32", true}, {"W_YTD", 2, "Double"}, {"W_TAX", 3, "Double"},
                {"W_NAME", 4, "Utf8"}, {"W_STREET_1", 5, "Utf8"}, {"W_STREET_2", 6, "Utf8"},
                {"W_CITY", 7, "Utf8"}, {"W_STATE", 8, "Utf8"}, {"W_ZIP", 9, "Utf8"}});
        } else {
            for (ui32 i = 0; i <= 90; ++i) {
                Add(TStringBuilder() << "/local/public/fdw_bench_" << (i < 10 ? "0" : "") << i, i + 1,
                    {{"id", 1, "Int32", true}, {"prev_id", 2, "Int32"}});
            }
        }
    }

    void Add(const TString& path, ui32 id, TVector<NNewYql::TColumnMetadata> columns) {
        auto schema = std::make_shared<NNewYql::TTableMetadata>();
        schema->Cluster = Cluster;
        schema->Path = path;
        schema->OwnerId = 1;
        schema->TableId = id;
        schema->SchemaVersion = 1;
        schema->Columns = std::move(columns);
        schema->KeyColumns = {schema->Columns.front().Name};
        Metadata.emplace(path, schema);

        auto& table = Tables->GetOrAddTable(Cluster, Database, path);
        auto& meta = table.Metadata;
        meta = MakeIntrusive<TKikimrTableMetadata>(Cluster, path);
        meta->DoesExist = true;
        meta->Kind = EKikimrTableKind::Datashard;
        meta->StoreType = EStoreType::Row;
        meta->PathId = TKikimrPathId(schema->OwnerId, schema->TableId);
        meta->SchemaVersion = schema->SchemaVersion;
        meta->KeyColumnNames = schema->KeyColumns;
        for (const auto& column : schema->Columns) {
            meta->Columns.emplace(column.Name, TKikimrColumnMetadata(column.Name, column.Id, column.Type, column.NotNull));
            meta->ColumnOrder.push_back(column.Name);
        }
        Y_ENSURE(table.Load(SchemaContext));
    }
};

TIntrusivePtr<TOpRoot> Lower(const TString& text, TExprContext& ctx, TTypeAnnotationContext& types,
                            const TCatalog& catalog, bool parameterized) {
    auto parsed = ParseQueryWithNewParser(text, {}, false);
    Y_ENSURE(parsed.IsOk(), parsed.Issues.ToString());
    const auto& script = *parsed.Ast;
    NNewYql::TNameResolutionSettings names{Cluster, catalog.Database, {}};
    NNewYql::TAstTypeAnnotationSettings settings;
    settings.Expressions.FlexibleTypes = true;
    if (parameterized) {
        settings.Parameters["$param_1"] = ctx.MakeType<TOptionalExprType>(ctx.MakeType<TDataExprType>(NYql::NUdf::EDataSlot::Int32));
        names.Parameters = settings.Parameters;
    }
    const auto resolved = NNewYql::ResolveNames(script, std::move(names),
        [&](const TString& cluster, const TString& path) {
            Y_ENSURE(cluster == Cluster);
            return catalog.Metadata.at(path);
        });
    Y_ENSURE(resolved.IsOk(), resolved.Issues.ToString());
    THashSet<TString> seen;
    for (const auto& [pragma, setting] : resolved.Names->ProviderPragmas) {
        Y_ENSURE(!setting.Default && seen.insert(setting.Name).second, "Unexpected pragma " << setting.Name);
        if (setting.Provider == "kikimr") {
            Y_ENSURE(setting.Values.size() == 1 && OptimizerPragmas.at(setting.Name) == setting.Values.front(),
                "Unexpected optimizer setting " << setting.Name);
        } else {
            Y_ENSURE(setting.Provider == "config" && setting.Name == "flags"
                && setting.Values == TVector<TString>({"DecimalCommonTypeConversionMode", "with_common_type_fixup"})
                && types.GetDecimalConversionMode() == EDecimalConversionMode::WithCommonTypeFixup,
                "Unsupported provider pragma");
        }
    }
    Y_ENSURE(seen.size() == OptimizerPragmas.size() + 1, "Missing FDW prelude");
    const auto annotations = NNewYql::AnnotateAst(script, *resolved.Names, ctx, types, settings);
    Y_ENSURE(annotations, ctx.IssueManager.GetIssues().ToString());
    const auto lookup = [&](const NNewYql::TTableMetadata& schema) {
        const auto& metadata = *catalog.Tables->ExistingTable(Cluster, schema.Path).Metadata;
        Y_ENSURE(metadata.PathId == TKikimrPathId(schema.OwnerId, schema.TableId)
            && metadata.SchemaVersion == schema.SchemaVersion, "Stale table");
        auto table = NNodes::Build<NNodes::TKqpTable>(ctx, TPositionHandle())
            .Path().Build(schema.Path).PathId().Build(metadata.PathId.ToString())
            .SysView().Build("").Version().Build(ToString(schema.SchemaVersion)).Done().Ptr();
        for (const auto& child : table->Children()) {
            child->SetTypeAnn(ctx.MakeType<TUnitExprType>());
        }
        table->SetTypeAnn(ctx.MakeType<TVoidExprType>());
        return NNewYql::TRboTable{table, NYql::EStorageType::RowStorage};
    };
    const auto& statement = std::get<NNewYql::TQueryStatement>(script.Statements.back().Value);
    auto root = NNewYql::LowerToRbo(*statement.Query, script, *resolved.Names, *annotations, ctx, lookup);
    root->PlanProps.ResultIndex = 0;
    return root;
}

// Frontend pruning leaves unused registry entries and different IU numbers.
// Compare the live graph by physical column, including the ordered result contract.
TString Signature(TOpRoot& root, TRBOContext& rbo) {
    Y_ENSURE(root.PlanProps.ResultIndex == 0 && !root.PlanProps.WithEffects && root.PlanProps.UnorderedResult);
    Y_ENSURE(rbo.TypeCtx.BlockEngineMode == EBlockEngineMode::Disable);
    Y_ENSURE(root.ComputeTypes(rbo) == IGraphTransformer::TStatus::Ok, rbo.ExprCtx.IssueManager.GetIssues().ToString());
    TStringBuilder out;
    THashMap<TInfoUnitId, TString> bindings;
    const auto scalar = [&](auto&& self, const TExprNode& node) -> void {
        if (node.IsCallable("Member")) {
            Y_ENSURE(node.Head().IsArgument() && node.Tail().IsAtom());
            out << bindings.at(FromString<TInfoUnitId>(node.Tail().Content()));
        } else if (node.IsAtom()) {
            out << "'" << node.Content() << "'";
        } else {
            Y_ENSURE(node.IsCallable());
            out << "(" << node.Content();
            for (const auto& child : node.Children()) {
                out << " ";
                self(self, *child);
            }
            out << ")";
        }
    };
    const auto visit = [&](auto&& self, const IOperator& op) -> void {
        switch (op.Kind) {
            case EOperator::Source: {
                const auto& read = CastOperator<TOpRead>(op);
                Y_ENSURE(read.StorageType == NYql::EStorageType::RowStorage && !read.RangeInfo && !read.Limit
                    && read.SortDir == ESortDir::None && !read.RequireSortedRead
                    && !read.OlapFilterLambda && !read.OriginalPredicate && !read.ForcePrimary && read.ForceIndex.empty());
                const NNodes::TKqpTable table(read.GetTable());
                out << "Read(" << table.Path().Value() << "," << table.PathId().Value()
                    << "," << table.Version().Value() << "," << table.SysView().Value();
                TVector<TString> columns;
                for (auto id : read.GetColumns()) {
                    auto name = table.Path().StringValue() + "." + root.PlanProps.InfoUnitRegistry.Get(id).GetColumnName();
                    Y_ENSURE(bindings.emplace(id, name).second);
                    columns.push_back(name);
                }
                std::sort(columns.begin(), columns.end());
                for (const auto& name : columns) {
                    out << "," << name;
                }
                out << ")";
                break;
            }
            case EOperator::Map: {
                const auto& map = CastOperator<TOpMap>(op);
                self(self, *map.GetInput());
                for (const auto& [id, element] : map.GetMapElements().Items()) {
                    const auto& expr = element.GetExpression();
                    Y_ENSURE(expr.IsColumnAccess());
                    Y_ENSURE(bindings.emplace(id, bindings.at(*expr.GetRawInputIUs().begin())).second);
                }
                break;
            }
            case EOperator::Filter: {
                const auto& filter = CastOperator<TOpFilter>(op);
                out << "Filter(";
                self(self, *filter.GetInput());
                out << ",";
                scalar(scalar, *filter.GetFilterExpression().GetExpressionBody());
                out << ")";
                break;
            }
            case EOperator::Join: {
                const auto& join = CastOperator<TOpJoin>(op);
                Y_ENSURE(!join.IsMarkJoin());
                out << join.JoinKind << "(";
                self(self, *join.GetLeftInput());
                out << ",";
                self(self, *join.GetRightInput());
                for (const auto& [left, right, equalNulls] : join.JoinKeys.Items()) {
                    Y_ENSURE(!equalNulls);
                    out << "," << bindings.at(left) << "=" << bindings.at(right);
                }
                for (const auto& filter : join.JoinFilters) {
                    out << ",";
                    scalar(scalar, *filter.GetExpressionBody());
                }
                out << ")";
                break;
            }
            default:
                ythrow yexception() << "Unexpected pre-CBO operator " << static_cast<ui32>(op.Kind);
        }
    };
    visit(visit, *root.GetInput());
    const auto* row = root.GetInput()->Type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    size_t i = 0;
    for (const auto& [id, name] : root.GetColumns().Items()) {
        const auto* type = row->FindItemType(rbo.ExprCtx.GetIndexAsString(id));
        Y_ENSURE(type && root.GetQueryColumns().at(i++) == name);
        out << " " << name << "=" << bindings.at(id) << ":" << FormatType(type);
    }
    Y_ENSURE(i == root.GetQueryColumns().size());
    return out;
}

} // namespace

TRunResult Run(const TString& caseName, const TString& payload, bool snapshot, bool verify) {
    static const TCatalog local(false);
    static const TCatalog warehouse(true);
    static const auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
    const auto& catalog = caseName == "tpcc_warehouse_tax" ? warehouse : local;
    TExprContext ctx;
    TTypeAnnotationContext types;
    static const auto config = MakeConfig();
    auto query = MakeIntrusive<TKikimrQueryContext>(registry.Get(), CreateDefaultTimeProvider(), CreateDefaultRandomProvider());
    query->Type = EKikimrQueryType::Query;
    query->PrepareOnly = true;
    auto opt = MakeIntrusive<NOpt::TKqpOptimizeContext>(Cluster, config, query, catalog.Tables, nullptr);
    auto core = CreateExtCallableTypeAnnotationTransformer(types);
    auto dq = NYql::NDq::CreateDqTypeAnnotationTransformer();
    auto kqp = NOpt::CreateKqpTypeAnnotationTransformer(Cluster, catalog.Tables, config);
    auto annotate = [&](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& context) {
        if (kqp->CanParse(*input)) {
            return kqp->Transform(input, output, context);
        }
        if (dq->CanParse(*input)) {
            return dq->Transform(input, output, context);
        }
        return core->Transform(input, output, context);
    };
    auto annotator = CreateTypeAnnotationTransformer(
        TAutoPtr<IGraphTransformer>(CreateFunctorTransformer(annotate).Release()), types);
    auto transformer = CreateKqpNewRBOTransformer(opt, types, std::move(annotator), *catalog.Tables,
        Cluster, catalog.Database, nullptr, *registry, nullptr);
    if (snapshot) {
        opt->PreCboSnapshot = payload;
    } else {
        const bool bound = caseName == "parameterized" || caseName == "tpcc_warehouse_tax";
        TPlanSnapshotBenchAccess::SetRoot(*transformer, Lower(payload, ctx, types, catalog, bound));
    }
    TRunResult result;
    result.FinishedNs = TPlanSnapshotBenchAccess::Optimize(*transformer, ctx, snapshot, [&](TOpRoot& root, TRBOContext& rbo) {
        if (verify) {
            const auto plan = SerializePlanRoot(root, ctx);
            auto copy = TryRestorePlanRoot(plan, rbo);
            Y_ENSURE(copy, "Cannot replay KQP's own snapshot");
            result.Signature = Signature(root, rbo);
            Y_ENSURE(result.Signature == Signature(*copy, rbo), "KQP round trip changed the plan");
        }
    });
    return result;
}

} // namespace NBench
} // namespace NKikimr::NKqp
