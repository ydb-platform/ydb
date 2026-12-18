#include "kqp_generic_plan.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/kqp/host/kqp_transform.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/core/kqp/sql/translator.h>
#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/utils/log/log.h>
#include <util/stream/str.h>

#include <algorithm>
#include <functional>
#include <memory>
#include <optional>
#include <util/string/cast.h>
#include <util/ysaveload.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYql;
using namespace NYql::NNodes;

// Only logical tables have numbered slots. An index is identified within its owning slot by name.
struct TSlotTables {
    struct TPhysicalTable {
        const TKikimrTableMetadata* Metadata;
        size_t Owner;
        TString IndexName;
        TString RealPath;
        bool Fixed;
        TString SlotPath; // the path of the table in the generic plan
    };

    TVector<TIntrusivePtr<TKikimrTableMetadata>> Roots;
    THashMap<TString, TPhysicalTable> ByPath;
    THashMap<TString, TString> SlotByRealPath;

    const TPhysicalTable* Find(TStringBuf path) const {
        const auto* key = SlotByRealPath.FindPtr(path);
        return ByPath.FindPtr(key ? TStringBuf(*key) : path);
    }

    const TPhysicalTable* Find(const TKqpTable& table) const {
        const auto* binding = Find(table.Path().Value());
        if (!binding || !table.SysView().Value().empty()
            || table.PathId().Value() != binding->Metadata->PathId.ToString()
            || table.Version().Value() != ToString(binding->Metadata->SchemaVersion)) {
            return nullptr;
        }
        return binding;
    }
};

bool DescribeTable(const TKikimrTableMetadata& meta, bool fixed, bool immutable, bool compareStatistics,
        TStringOutput& out, TVector<TGenericPlanTableStats>& sizes, const TTypeAnnotationContext* types) {
    if (!meta.DoesExist || meta.Kind != EKikimrTableKind::Datashard || meta.TableType != ETableType::Table
        || meta.StoreType != EStoreType::Row || meta.Temporary || !meta.SysView.empty()
        || !meta.Attributes.empty() || meta.WritesToTableAreDisabled) {
        return false;
    }
    if (compareStatistics && !meta.MultiColumnStatistics.empty()) {
        return false;
    }
    const auto* columnStats = [&]() -> decltype(types->ColumnStatisticsByTableName.begin()->second.Get()) {
        if (!compareStatistics || !types) {
            return nullptr;
        }
        const auto stats = types->ColumnStatisticsByTableName.find(meta.Name);
        return stats == types->ColumnStatisticsByTableName.end() ? nullptr : stats->second.Get();
    }();
    if (columnStats && !columnStats->MultiData.empty()) {
        return false;
    }
    if (fixed) {
        ::SaveMany(&out, meta.Name, meta.PathId.ToString(), meta.SchemaVersion);
    }
    ::SaveMany(&out, meta.KeyColumnNames, meta.ColumnOrder, meta.TableSettings.PartitionBy, meta.PartitionedByColumns,
        immutable);
    if (compareStatistics) {
        sizes.push_back({meta.RecordsCount, meta.DataSize, meta.ShardsCount});
        ::Save(&out, meta.StatsLoaded);
    }
    ::Save(&out, meta.Columns.size());
    for (const auto& [name, column] : meta.Columns) {
        if (column.IsBuildInProgress || column.SetNotNullInProgress || column.DefaultExpression) {
            return false;
        }
        const auto* estimate = columnStats ? columnStats->Data.FindPtr(name) : nullptr;
        ::Save(&out, estimate != nullptr);
        if (estimate) {
            if (estimate->CountMinSketch || estimate->EqWidthHistogramEstimator) {
                return false;
            }
            ::SaveMany(&out, estimate->Type, estimate->NumUniqueVals.has_value(), estimate->HyperLogLog.has_value());
            if (estimate->NumUniqueVals) {
                sizes.back().ColumnEstimates.push_back(*estimate->NumUniqueVals);
            }
            if (estimate->HyperLogLog) {
                sizes.back().ColumnEstimates.push_back(*estimate->HyperLogLog);
            }
        }
        NKikimrKqp::TKqpColumnMetadataProto proto;
        column.ToMessage(&proto);
        ::SaveMany(&out, name, column.TypeMod, TString(proto.SerializeAsString()));
    }
    return true;
}

// Describes a bound table with its indexes: the schema part of the generic plan key for its slot.
bool DescribeBoundTable(const TKikimrTableMetadata& root, bool compareStatistics, const TTypeAnnotationContext* types,
        TStringOutput& out, TVector<TGenericPlanTableStats>& sizes, const std::function<bool(const TKikimrTableMetadata&, const TString&)>& onTable) {
    if (root.IsIndexImplTable || root.ImplTables.size() != root.Indexes.size()) {
        return false;
    }
    if (!DescribeTable(root, /*fixed=*/false, /*immutable=*/false, compareStatistics, out, sizes, types) || !onTable(root, {})) {
        return false;
    }
    ::Save(&out, root.Indexes.size());
    for (size_t i = 0; i < root.Indexes.size(); ++i) {
        const auto& index = root.Indexes[i];
        auto impl = root.ImplTables[i];
        using EType = TIndexDescription::EType;
        if ((index.Type != EType::GlobalSync && index.Type != EType::GlobalAsync && index.Type != EType::GlobalSyncUnique)
            || index.State != TIndexDescription::EIndexState::Ready || !impl || impl->Next) {
            return false;
        }
        NKikimrKqp::TIndexDescriptionProto proto;
        index.ToMessage(&proto);
        proto.ClearPathOwnerId();
        proto.ClearLocalPathId();
        proto.ClearSchemaVersion();
        ::Save(&out, TString(proto.SerializeAsString()));
        if (!DescribeTable(*impl, /*fixed=*/false, /*immutable=*/false, compareStatistics, out, sizes, types) || !onTable(*impl, index.Name)) {
            return false;
        }
    }
    return true;
}


// Bound tables first, in the order of their logical names, then the fixed ones by path.
bool DescribeSlots(const TVector<TString>& paths, TKikimrSessionContext& session, const TString& cluster,
        TSlotTables& tables, TString& boundSignature, TString& fixedSignature,
        TVector<TGenericPlanTableStats>& sizes, TTypeAnnotationContext& types) {
    const auto& loaded = session.Tables().GetTables();
    // At level 3 and above large changes in estimates can change the best join strategy.
    const bool compareStatistics = session.Config().CostBasedOptimizationLevel.Get()
        .GetOrElse(session.Config().GetDefaultCostBasedOptimizationLevel()) >= 3;
    TVector<TString> bound, fixed;
    for (const auto& path : paths) {
        (session.Tables().IsBoundPath(path) ? bound : fixed).push_back(path);
    }
    // Logical names sort the same way as the slot paths, which share one prefix.
    std::sort(bound.begin(), bound.end());
    std::sort(fixed.begin(), fixed.end());
    TStringOutput boundOut(boundSignature);
    TStringOutput fixedOut(fixedSignature);
    THashSet<TString> physicalIds;
    // TablePathPrefix can leave extra slashes in the registered names. Build a canonical
    // index only if a direct lookup fails, and keep the original key for IsTableImmutable.
    std::optional<THashMap<TString, decltype(loaded.begin())>> byPath;
    const auto find = [&](const TString& path) {
        auto it = loaded.find(std::make_pair(cluster, path));
        if (it == loaded.end()) {
            if (!byPath) {
                byPath.emplace(loaded.size());
                for (auto entry = loaded.begin(); entry != loaded.end(); ++entry) {
                    if (entry->first.first == cluster) {
                        byPath->emplace(CanonizePath(entry->first.second), entry);
                    }
                }
            }
            it = byPath->Value(path, loaded.end());
        }
        return it == loaded.end() || !it->second.Metadata || CanonizePath(it->second.Metadata->Name) != path ? loaded.end() : it;
    };
    for (const auto& path : bound) {
        const auto it = find(path);
        if (it == loaded.end()) {
            return false;
        }
        const size_t slot = tables.Roots.size();
        tables.Roots.push_back(it->second.Metadata);
        const auto* bindings = session.Tables().GetBindings();
        const TMaybe<TString> logical = bindings ? bindings->LogicalNameOf(path) : TMaybe<TString>();
        if (!logical) {
            return false;
        }
        ::Save(&boundOut, *logical);
        const auto record = [&](const TKikimrTableMetadata& meta, const TString& indexName) {
            // A self-join with distinct slots for the same table must skip generic reuse.
            const auto real = session.Tables().ResolveTableSlotPath(meta.Name);
            tables.SlotByRealPath.emplace(real, meta.Name);
            return physicalIds.insert(meta.PathId.ToString()).second
                && tables.ByPath.emplace(meta.Name, TSlotTables::TPhysicalTable{&meta, slot, indexName, real, false, meta.Name}).second;
        };
        if (!DescribeBoundTable(*it->second.Metadata, compareStatistics, &types, boundOut, sizes, record)) {
            return false;
        }
        // The compiler registers the index tables under their own names as well.
        for (const auto& impl : it->second.Metadata->ImplTables) {
            const auto* desc = impl ? loaded.FindPtr(std::make_pair(cluster, impl->Name)) : nullptr;
            if (!desc || desc->Metadata.Get() != impl.Get()) {
                return false;
            }
        }
    }
    for (const auto& path : fixed) {
        const auto it = find(path);
        if (it == loaded.end()) {
            return false;
        }
        const auto& root = *it->second.Metadata;
        if (root.IsIndexImplTable || root.ImplTables.size() != root.Indexes.size()) {
            return false;
        }
        const size_t slot = tables.Roots.size();
        tables.Roots.push_back(it->second.Metadata);
        ::Save(&fixedOut, path);
        const auto record = [&](const TKikimrTableMetadata& meta, const TString& indexName, const TString& loadedPath) {
            tables.SlotByRealPath.emplace(meta.Name, meta.Name);
            return physicalIds.insert(meta.PathId.ToString()).second
                && tables.ByPath.emplace(meta.Name, TSlotTables::TPhysicalTable{&meta, slot, indexName, meta.Name, true, meta.Name}).second
                && DescribeTable(meta, true, session.Tables().IsTableImmutable(cluster, loadedPath), compareStatistics, fixedOut, sizes, &types);
        };
        if (!record(root, {}, it->first.second)) {
            return false;
        }
        ::Save(&fixedOut, root.Indexes.size());
        for (size_t i = 0; i < root.Indexes.size(); ++i) {
            NKikimrKqp::TIndexDescriptionProto proto;
            root.Indexes[i].ToMessage(&proto);
            ::Save(&fixedOut, TString(proto.SerializeAsString()));
            for (auto impl = root.ImplTables[i]; impl; impl = impl->Next) {
                const auto* desc = loaded.FindPtr(std::make_pair(cluster, impl->Name));
                if (!desc || desc->Metadata.Get() != impl.Get() || !record(*impl, root.Indexes[i].Name, impl->Name)) {
                    return false;
                }
            }
        }
    }
    return tables.ByPath.size() == loaded.size();
}

// Lookup only needs to check typed references. Arbitrary literals can contain the
// current table path. Only the graph we store must be free of physical bindings.
bool ValidateTableReferences(const TExprNode::TPtr& graph, const TSlotTables& tables) {
    bool valid = true;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (valid && node->IsCallable("KqpTable")) {
            valid = tables.Find(TKqpTable(node)) != nullptr;
            return false;
        }
        return valid;
    });
    return valid;
}

// Only bound tables get slots. Keep every other KqpTable bound to its original path, ID and version.
TExprNode::TPtr NormalizeTables(TExprNode::TPtr graph, const TSlotTables& tables, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replace;
    bool valid = true;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("KqpTable")) {
            const auto* binding = tables.Find(TKqpTable(node));
            if (!binding) {
                valid = false;
            } else if (!binding->Fixed) {
                replace[node.Get()] = ctx.NewCallable(node->Pos(), "TableSlot", {
                    ctx.NewAtom(node->Pos(), ToString(binding->Owner)), ctx.NewAtom(node->Pos(), binding->IndexName)});
            }
            return false;
        }
        if (node->IsAtom()) {
            for (const auto& [_, binding] : tables.ByPath) {
                if (!binding.Fixed && (node->Content().Contains(binding.RealPath)
                    || node->Content() == binding.Metadata->PathId.ToString())) {
                    valid = false;
                }
            }
        }
        return valid;
    });
    if (!valid) {
        return {};
    }
    return ctx.ReplaceNodes(std::move(graph), replace);
}

TExprNode::TPtr BindGenericPlan(const TGenericPlan& plan, const TSlotTables& tables, TPositionHandle pos, TExprContext& ctx) {
    auto graph = DeserializeGraph(pos, plan.Graph, ctx);
    if (!graph) {
        return {};
    }
    TNodeOnNodeOwnedMap replace;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("TableSlot")) {
            const size_t slot = FromString<size_t>(node->Head().Content());
            const auto& root = tables.Roots.at(slot);
            const auto indexName = node->Tail().Content();
            const auto table = indexName.empty() ? root : root->GetIndex(indexName).first;
            replace[node.Get()] = NOpt::BuildTableMeta(*table, node->Pos(), ctx).Ptr();
            return false;
        }
        return true;
    });
    return ctx.ReplaceNodes(std::move(graph), replace);
}

// All native physical table operands (including index tables in sinks) have this
// message type. Walk populated messages only; external provider payloads are opaque.
using TPhysicalTableResolver = std::function<const TSlotTables::TPhysicalTable*(TStringBuf path)>;

bool BindPhysicalTables(google::protobuf::Message& message, const TPhysicalTableResolver& find, bool bind);

bool BindPhysicalTables(google::protobuf::Message& message, const TSlotTables& tables, bool bind) {
    return BindPhysicalTables(message, [&](TStringBuf path) { return tables.Find(path); }, bind);
}

bool BindPhysicalTables(google::protobuf::Message& message, const TPhysicalTableResolver& find, bool bind) {
    if (message.GetDescriptor() == NKqpProto::TKqpPhyTableId::descriptor()) {
        auto& table = static_cast<NKqpProto::TKqpPhyTableId&>(message);
        const auto* ref = find(table.GetPath());
        if (!ref) {
            return false;
        }
        if (!ref->Fixed) {
            if (bind) {
                table.SetPath(ref->RealPath);
                table.SetOwnerId(ref->Metadata->PathId.OwnerId());
                table.SetTableId(ref->Metadata->PathId.TableId());
                table.SetVersion(ref->Metadata->SchemaVersion);
            } else {
                if (table.GetOwnerId() != ref->Metadata->PathId.OwnerId()
                    || table.GetTableId() != ref->Metadata->PathId.TableId()
                    || table.GetVersion() != ref->Metadata->SchemaVersion) {
                    return false;
                }
                table.Clear();
                table.SetPath(ref->SlotPath);
            }
        }
        return true;
    }
    if (message.GetDescriptor() == google::protobuf::Any::descriptor()) {
        return false;
    }
    const auto* reflection = message.GetReflection();
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(message, &fields);
    for (const auto* field : fields) {
        if (field->cpp_type() != google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
            continue;
        }
        if (field->is_repeated()) {
            for (int i = 0; i < reflection->FieldSize(message, field); ++i) {
                if (!BindPhysicalTables(*reflection->MutableRepeatedMessage(&message, field, i), find, bind)) {
                    return false;
                }
            }
        } else if (!BindPhysicalTables(*reflection->MutableMessage(&message, field), find, bind)) {
            return false;
        }
    }
    return true;
}

struct TSlotState {
    TSlotTables Tables;
    TVector<TGenericPlanTableStats> Sizes;
    std::optional<TGenericPlanKey> Key;
    TGenericPlanPtr Candidate;
};

class TGenericPlanLookupTransformer final : public TGraphTransformerBase {
public:
    using TLookup = std::function<TGenericPlanFuture(const TExprNode::TPtr&)>;

    TGenericPlanLookupTransformer(std::shared_ptr<TSlotState> state, TLookup lookup)
        : State(std::move(state))
        , Lookup(std::move(lookup))
    {}

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) override {
        output = input;
        if (LookedUp) {
            return TStatus::Ok;
        }
        LookedUp = true;
        Pending = Lookup(input);
        if (!Pending.Initialized()) {
            return TStatus::Ok;
        }
        if (!Pending.IsReady()) {
            return TStatus::Async;
        }
        return DoApplyAsyncChanges(input, output, ctx);
    }

    NThreading::TFuture<void> DoGetAsyncFuture(const TExprNode&) override {
        return Pending.IgnoreResult();
    }

    TStatus DoApplyAsyncChanges(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext&) override {
        output = input;
        State->Candidate = Pending.GetValue();
        Pending = {};
        return TStatus::Ok;
    }

    void Rewind() override {
        LookedUp = false;
        Pending = {};
    }

private:
    std::shared_ptr<TSlotState> State;
    TLookup Lookup;
    TGenericPlanFuture Pending;
    bool LookedUp = false;
};

} // namespace

void TGenericPlanner::SetProgram(const TString& sql, TExprNode::TPtr program) {
    Sql = sql;
    Program = std::move(program);
}

bool TGenericPlanner::Prepare(NOpt::TKqpOptimizeContext& opt, const TKiDataQueryBlocks& blocks) {
    const auto& planner = opt.QueryCtx->GenericPlanner;
    if (!planner) {
        return false;
    }
    const auto& user = opt.UserRequestContext;
    auto program = std::move(planner->Program);
    if (!program || !opt.Tables->HasTableSlots()
        || (user && (user->IsStreamingQuery || user->StreamingDisposition))
        || opt.OptimizerInput.PreCboGraph || opt.OptimizerInput.PeepholeLookup || opt.GetOverrideStatistics()) {
        return false;
    }
    TVector<TString> paths;
    THashSet<TString> seen;
    for (const auto& block : blocks) {
        for (const auto& operation : block.Operations()) {
            auto path = CanonizePath(operation.Table().StringValue());
            if (seen.insert(path).second) {
                paths.push_back(std::move(path));
            }
        }
    }
    if (FindNode(program, [](const TExprNode::TPtr& node) {
        if (auto source = TMaybeNode<TCoDataSource>(node)) {
            return !source.Cast().Category().Ref().IsAtom({"kikimr", "config", "ydb"});
        }
        if (auto sink = TMaybeNode<TCoDataSink>(node)) {
            return !sink.Cast().Category().Ref().IsAtom({"kikimr", "result"});
        }
        return node->IsCallable({"EvaluateExpr", "EvaluateAtom", "EvaluateType"});
    })) {
        return false;
    }
    // The bindings pragma comes first; the text after it is shared by requests over other tables.
    const auto body = TableBindingsQueryBody(planner->Sql);
    if (!body) {
        return false;
    }
    planner->LogicalText = TString(*body);
    planner->Paths = std::move(paths);
    return true;
}

TAutoPtr<NYql::IGraphTransformer> CreateKqpBindTableSlotsTransformer(TIntrusivePtr<TKikimrSessionContext> session) {
    return CreateSinglePassFunctorTransformer([session](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        auto& tables = session->Tables();
        if (!tables.HasTableSlots()) {
            return IGraphTransformer::TStatus::Ok;
        }
        tables.BindTableSlots();
        TNodeOnNodeOwnedMap replace;
        VisitExpr(input, [&](const TExprNode::TPtr& node) {
            if (const auto table = TMaybeNode<TKqpTable>(node)) {
                const auto path = table.Cast().Path();
                const auto real = tables.ResolveTableSlotPath(path.Value());
                if (real != path.Value()) {
                    replace[node.Get()] = ctx.ChangeChild(*node, TKqpTable::idx_Path, ctx.NewAtom(path.Pos(), real, path.Ref().Flags()));
                }
                return false;
            }
            return true;
        });
        if (!replace.empty()) {
            output = ctx.ReplaceNodes(TExprNode::TPtr(input), replace);
        }
        return IGraphTransformer::TStatus::Ok;
    }).Release();
}

TAutoPtr<NYql::IGraphTransformer> TGenericPlanner::Wrap(TAutoPtr<NYql::IGraphTransformer> prepare, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
        TIntrusivePtr<TKikimrSessionContext> session, const TString& cluster, TTypeAnnotationContext& types,
        TKqlTransformContext& transform, bool newRbo) {
    const auto planner = session->Query().GenericPlanner;
    auto state = std::make_shared<TSlotState>();
    auto lookup = [planner, state, session, cluster, &types, newRbo](const TExprNode::TPtr& input) -> TGenericPlanFuture {
        planner->Result = {};
        state->Candidate.reset();
        const auto& settings = *planner->Settings;
        state->Tables = {};
        state->Sizes.clear();
        TString boundSignature, fixedSignature;
        state->Key.reset();
        if (!DescribeSlots(planner->Paths, *session, cluster, state->Tables, boundSignature, fixedSignature, state->Sizes, types)) {
            YQL_CLOG(DEBUG, ProviderKqp) << "Generic plan skipped: unsupported table metadata";
            return {};
        }
        if (!ValidateTableReferences(input, state->Tables)) {
            YQL_CLOG(DEBUG, ProviderKqp) << "Generic plan skipped: optimizer input has an unrecognized table reference";
            return {};
        }
        TString key;
        TStringOutput out(key);
        ::SaveMany(&out, newRbo, planner->LogicalText, boundSignature, fixedSignature);
        state->Key.emplace(settings.QueryContext, settings.DisablePgCompatibility, settings.ConfigGeneration, std::move(key));
        if (!settings.Lookup) {
            return {};
        }
        TCompileTraceScope trace(session->Query().CompileTrace.Get(), TCompileTraceLevels::Step, "Lookup generic plan");
        auto result = settings.Lookup(*state->Key, state->Sizes);
        trace.SetSuccess(true);
        return result;
    };
    auto bind = CreateSinglePassFunctorTransformer([planner, state, session, cluster, &transform, newRbo](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        planner->Result.Reused = state->Candidate;
        session->Tables().BindTableSlots();
        auto& prepared = *transform.QueryCtx->PreparingQuery;
        auto& physical = *prepared.MutablePhysicalQuery();
        if (!physical.ParseFromString(state->Candidate->PhysicalQuery) || !BindPhysicalTables(physical, state->Tables, true)) {
            return IGraphTransformer::TStatus::Error;
        }
        // The compiler describes the tables of this request itself.
        for (const auto& block : *transform.DataQueryBlocks) {
            for (auto& op : TableOperationsToProto(block.Operations(), ctx)) {
                AddQueryTableAccess(std::move(op), cluster, session->Tables(), physical);
            }
        }
        prepared.SetVersion(NKikimrKqp::TPreparedQuery::VERSION_PHYSICAL_V1);
        output = BindGenericPlan(*state->Candidate, state->Tables, input->Pos(), ctx);
        if (output && newRbo) {
            NJson::TJsonValue plan;
            if (!NJson::ReadJsonTree(state->Candidate->ExplainJson, &plan)) {
                return IGraphTransformer::TStatus::Error;
            }
            transform.PlanJson = std::move(plan);
        }
        return output ? IGraphTransformer::TStatus::Ok : IGraphTransformer::TStatus::Error;
    });
    auto finish = CreateSinglePassFunctorTransformer([&transform](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        // EXPLAIN uses both the final graph and the graph before the old optimizer's peephole pass.
        output = input->ChildPtr(0);
        transform.ExplainTransformerInput = input->ChildPtr(1);
        TKqpPhysicalQuery query(output);
        auto& physical = *transform.QueryCtx->PreparingQuery->MutablePhysicalQuery();
        for (size_t t = 0; t < query.Transactions().Size(); ++t) {
            const auto stages = query.Transactions().Item(t).Stages();
            for (size_t i = 0; i < stages.Size(); ++i) {
                physical.MutableTransactions(t)->MutableStages(i)->SetProgramAst(KqpExprToPrettyString(stages.Item(i).Program(), ctx));
            }
        }
        return IGraphTransformer::TStatus::Ok;
    });
    auto capture = CreateSinglePassFunctorTransformer([planner, state, &transform, newRbo](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        if (!state->Key || !transform.ExplainTransformerInput || transform.CacheOutput.PreCboGraph || !transform.CacheOutput.NewPeephole.empty()) {
            return IGraphTransformer::TStatus::Ok;
        }
        const auto& compiled = transform.QueryCtx->PreparingQuery->GetPhysicalQuery();
        if (compiled.ByteSizeLong() > TGenericPlan::MaxBytes) {
            return IGraphTransformer::TStatus::Ok;
        }
        auto graphs = ctx.NewList(input->Pos(), {input, transform.ExplainTransformerInput});
        auto normalized = NormalizeTables(graphs, state->Tables, ctx);
        if (!normalized) {
            return IGraphTransformer::TStatus::Ok;
        }
        auto plan = std::make_shared<TGenericPlan>(TGenericPlan{*state->Key,
            SerializeGraph(*normalized, ctx, TSerializedExprGraphComponents::Positions), state->Sizes, {}, {}});
        NKqpProto::TKqpPhyQuery physical(compiled);
        // The table operations and infos describe the tables of the request that reuses the plan.
        physical.ClearTableOps();
        physical.ClearTableInfos();
        for (auto& tx : *physical.MutableTransactions()) {
            for (auto& stage : *tx.MutableStages()) {
                stage.ClearProgramAst();
            }
        }
        if (!BindPhysicalTables(physical, state->Tables, false)) {
            return IGraphTransformer::TStatus::Ok;
        }
        plan->PhysicalQuery = physical.SerializeAsString();
        if (newRbo) {
            if (!transform.PlanJson) {
                return IGraphTransformer::TStatus::Ok;
            }
            NJsonWriter::TBuf writer;
            writer.WriteJsonValue(&*transform.PlanJson, false, PREC_NDIGITS, 17);
            plan->ExplainJson = writer.Str();
        }
        if (plan->ByteSize() <= TGenericPlan::MaxBytes) {
            planner->Result.Captured = std::move(plan);
        }
        return IGraphTransformer::TStatus::Ok;
    });
    auto reuseOrPrepare = CreateChoiceGraphTransformer([state](const TExprNode::TPtr&, TExprContext&) {
        return state->Candidate != nullptr;
    },
        TTransformStage(CreateCompositeGraphTransformer({
            TTransformStage(bind.Release(), "BindGenericPlan", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(annotateBoundPlan, "AnnotateGenericExplainGraphs", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(finish.Release(), "RestoreGenericExplainGraphs", TIssuesIds::DEFAULT_ERROR)
        }, false), "ReuseGenericPlan", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(CreateCompositeGraphTransformer({
            TTransformStage(prepare, "PreparePhysicalQuery", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(capture.Release(), "CaptureGenericPlan", TIssuesIds::DEFAULT_ERROR)
        }, false), "PrepareAndCapture", TIssuesIds::DEFAULT_ERROR));
    return CreateCompositeGraphTransformer({
        TTransformStage(new TGenericPlanLookupTransformer(state, std::move(lookup)), "LookupGenericPlan", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(reuseOrPrepare, "ReuseOrPrepareGenericPlan", TIssuesIds::DEFAULT_ERROR)
    }, false);
}

} // namespace NKikimr::NKqp
