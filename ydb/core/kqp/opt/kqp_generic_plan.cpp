#include "kqp_generic_plan.h"

#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/opt/rbo/explain/kqp_explain_json.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/kqp_physical.pb.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/utils/log/log.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>
#include <library/cpp/threading/future/wait/wait.h>

#include <util/stream/str.h>
#include <util/ysaveload.h>

#include <new>
#include <optional>

namespace NKikimr::NKqp {
namespace {

using namespace NYql;
using namespace NYql::NNodes;

// A bound table or one of its index tables: its slot in a plan and its identity in a request.
struct TBoundTable {
    TString Slot;
    TString Path;
    ui64 OwnerId = 0;
    ui64 TableId = 0;
    ui64 SchemaVersion = 0;
};

class TBoundTables {
public:
    // Two slots of one physical table could not be told apart in a plan.
    bool Add(const TString& slot, const TKikimrTableMetadata& meta) {
        TBoundTable table{slot, CanonizePath(meta.Name), meta.PathId.OwnerId(), meta.PathId.TableId(), meta.SchemaVersion};
        return SlotByPath.emplace(table.Path, slot).second && BySlot.emplace(slot, std::move(table)).second;
    }

    const TBoundTable* FindSlot(const TString& slot) const {
        return BySlot.FindPtr(slot);
    }

    const TBoundTable* FindPath(const TString& path) const {
        const auto* slot = SlotByPath.FindPtr(CanonizePath(path));
        return slot ? BySlot.FindPtr(*slot) : nullptr;
    }

    THashSet<TKikimrPathId> PhysicalIds() const {
        THashSet<TKikimrPathId> ids;
        for (const auto& [_, table] : BySlot) {
            ids.emplace(table.OwnerId, table.TableId);
        }
        return ids;
    }

    const THashMap<TString, TBoundTable>& All() const {
        return BySlot;
    }

private:
    THashMap<TString, TBoundTable> BySlot;
    THashMap<TString, TString> SlotByPath;
};

bool IsSlot(const TString& path) {
    return path.StartsWith(TTableBindings::Prefix);
}

bool DescribeTable(const TKikimrTableMetadata& meta, TStringOutput& out) {
    if (!meta.DoesExist || meta.Kind != EKikimrTableKind::Datashard || meta.TableType != ETableType::Table
        || meta.StoreType != EStoreType::Row || meta.Temporary || !meta.SysView.empty()
        || !meta.Attributes.empty() || meta.WritesToTableAreDisabled) {
        return false;
    }
    ::SaveMany(&out, meta.KeyColumnNames, meta.ColumnOrder, meta.TableSettings.PartitionBy, meta.PartitionedByColumns);
    ::Save(&out, meta.Columns.size());
    for (const auto& [name, column] : meta.Columns) {
        if (column.IsBuildInProgress || column.SetNotNullInProgress || column.DefaultExpression) {
            return false;
        }
        NKikimrKqp::TKqpColumnMetadataProto proto;
        column.ToMessage(&proto);
        ::SaveMany(&out, name, column.TypeMod, TString(proto.SerializeAsString()));
    }
    return true;
}

// The schema of a bound table with its index tables. An index table gets the slot of its table
// followed by the same tail as its physical path.
bool DescribeBinding(const TString& logical, const TKikimrTableMetadata& root, TStringOutput& out, TBoundTables& tables) {
    if (root.IsIndexImplTable || root.ImplTables.size() != root.Indexes.size()) {
        return false;
    }
    ::Save(&out, logical);
    if (!DescribeTable(root, out) || !tables.Add(logical, root)) {
        return false;
    }
    ::Save(&out, root.Indexes.size());
    const auto rootPath = CanonizePath(root.Name);
    for (size_t i = 0; i < root.Indexes.size(); ++i) {
        const auto& index = root.Indexes[i];
        const auto& impl = root.ImplTables[i];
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
        const auto slot = TTableBindings::IndexSlot(logical, rootPath, CanonizePath(impl->Name));
        if (!slot || !DescribeTable(*impl, out) || !tables.Add(*slot, *impl)) {
            return false;
        }
    }
    return true;
}

bool HasColumnStatistics(const TTypeAnnotationContext& types) {
    for (const auto& [_, stats] : types.ColumnStatisticsByTableName) {
        if (!stats) {
            continue;
        }
        if (!stats->MultiData.empty()) {
            return true;
        }
        for (const auto& [_, column] : stats->Data) {
            if (column.CountMinSketch || column.EqWidthHistogramEstimator || column.NumUniqueVals.has_value()
                || column.HyperLogLog.has_value()) {
                return true;
            }
        }
    }
    return false;
}

using TLoadedTables = THashMap<TString, const TKikimrTableMetadata*>;

bool AppendSize(const TKikimrTableMetadata& meta, TVector<TGenericPlanTableStats>& sizes) {
    if (!meta.StatsLoaded || !meta.MultiColumnStatistics.empty()) {
        return false;
    }
    sizes.push_back({meta.RecordsCount, meta.DataSize});
    return true;
}

// The schema of the bound tables in the order of their logical names: the table part of a plan key.
bool DescribeBindings(const TTableBindings& bindings, const TLoadedTables& loaded, TString& signature, TBoundTables& tables,
        TVector<TGenericPlanTableStats>* sizes = nullptr) {
    TStringOutput out(signature);
    for (const auto& [logical, physical] : bindings.Entries()) {
        const auto* meta = loaded.Value(CanonizePath(physical), nullptr);
        if (!meta || !DescribeBinding(logical, *meta, out, tables)) {
            return false;
        }
        if (sizes) {
            if (!AppendSize(*meta, *sizes)) {
                return false;
            }
            for (const auto& impl : meta->ImplTables) {
                if (!AppendSize(*impl, *sizes)) {
                    return false;
                }
            }
        }
    }
    return true;
}

TGenericPlanKey MakeKey(const TGenericPlanSettings& settings, const TString& logicalText, const TString& signature) {
    TString data;
    TStringOutput out(data);
    ::SaveMany(&out, logicalText, signature);
    return TGenericPlanKey(settings.QueryContext, settings.DisablePgCompatibility, settings.ConfigGeneration, std::move(data));
}

// Every native table operand of a physical query has this message type. External provider payloads are opaque.
bool VisitTableIds(google::protobuf::Message& message, const std::function<bool(NKqpProto::TKqpPhyTableId&)>& visit) {
    if (message.GetDescriptor() == NKqpProto::TKqpPhyTableId::descriptor()) {
        return visit(static_cast<NKqpProto::TKqpPhyTableId&>(message));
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
                if (!VisitTableIds(*reflection->MutableRepeatedMessage(&message, field, i), visit)) {
                    return false;
                }
            }
        } else if (!VisitTableIds(*reflection->MutableMessage(&message, field), visit)) {
            return false;
        }
    }
    return true;
}

using TReplacePath = std::function<const TString*(const TString&)>;

void ReplaceJsonStrings(NJson::TJsonValue& value, const TReplacePath& replace) {
    switch (value.GetType()) {
        case NJson::JSON_STRING:
            if (const auto* next = replace(value.GetStringSafe())) {
                value = *next;
            }
            break;
        case NJson::JSON_ARRAY:
            for (auto& item : value.GetArraySafe()) {
                ReplaceJsonStrings(item, replace);
            }
            break;
        case NJson::JSON_MAP: {
            auto& fields = value.GetMapSafe();
            // RBO read operators also display a short table name derived from Path.
            const auto* path = fields.FindPtr("Path");
            const auto* table = fields.FindPtr("Table");
            if (path && path->IsString() && table && *path != *table) {
                if (const auto* next = replace(path->GetStringSafe())) {
                    SetRboReadTable(value, *next);
                }
            }
            for (auto& [_, item] : fields) {
                ReplaceJsonStrings(item, replace);
            }
            break;
        }
        default:
            break;
    }
}

// Progress updates use the transaction plans independently of the query plan.
bool ReplacePlanPaths(NKqpProto::TKqpPhyQuery& query, const TReplacePath& replace) {
    // New RBO attaches the same plan to every transaction. Rewrite consecutive copies once.
    TString previous;
    TString rewritten;
    auto rewrite = [&](TString& json) {
        if (json == previous) {
            json = rewritten;
            return true;
        }
        NJson::TJsonValue plan;
        if (!NJson::ReadJsonTree(json, &plan)) {
            return false;
        }
        ReplaceJsonStrings(plan, replace);
        NJsonWriter::TBuf writer;
        writer.WriteJsonValue(&plan, /*sortKeys=*/true, PREC_NDIGITS, 17);
        previous = std::move(json);
        rewritten = writer.Str();
        json = rewritten;
        return true;
    };
    for (auto& tx : *query.MutableTransactions()) {
        if (!tx.GetPlan().empty() && !rewrite(*tx.MutablePlan())) {
            return false;
        }
    }
    return query.GetQueryPlan().empty() || rewrite(*query.MutableQueryPlan());
}

// The stored form of a plan names the bound tables by their slots.
bool UnbindTables(NKqpProto::TKqpPhyQuery& query, const TBoundTables& tables) {
    const bool unbound = VisitTableIds(query, [&](NKqpProto::TKqpPhyTableId& id) {
        const auto* table = tables.FindPath(id.GetPath());
        if (!table) {
            return true; // a fixed table keeps its identity
        }
        if (id.GetOwnerId() != table->OwnerId || id.GetTableId() != table->TableId || id.GetVersion() != table->SchemaVersion) {
            return false;
        }
        id.Clear();
        id.SetPath(table->Slot);
        return true;
    });
    if (!unbound) {
        return false;
    }
    for (auto& op : *query.MutableTableOps()) {
        if (const auto* table = tables.FindPath(op.GetTable())) {
            op.SetTable(table->Slot);
        }
    }
    for (auto& info : *query.MutableTableInfos()) {
        if (const auto* table = tables.FindPath(info.GetTableName())) {
            info.SetTableName(table->Slot);
            info.ClearTableId();
            info.ClearSchemaVersion();
        }
    }
    return ReplacePlanPaths(query, [&](const TString& value) {
        const auto* table = tables.FindPath(value);
        return table ? &table->Slot : nullptr;
    });
}

bool BindTables(NKqpProto::TKqpPhyQuery& query, const TBoundTables& tables) {
    const bool bound = VisitTableIds(query, [&](NKqpProto::TKqpPhyTableId& id) {
        if (!IsSlot(id.GetPath())) {
            return true;
        }
        const auto* table = tables.FindSlot(id.GetPath());
        if (!table) {
            return false;
        }
        id.SetPath(table->Path);
        id.SetOwnerId(table->OwnerId);
        id.SetTableId(table->TableId);
        id.SetVersion(table->SchemaVersion);
        return true;
    });
    if (!bound) {
        return false;
    }
    for (auto& op : *query.MutableTableOps()) {
        if (IsSlot(op.GetTable())) {
            const auto* table = tables.FindSlot(op.GetTable());
            if (!table) {
                return false;
            }
            op.SetTable(table->Path);
        }
    }
    for (auto& info : *query.MutableTableInfos()) {
        if (IsSlot(info.GetTableName())) {
            const auto* table = tables.FindSlot(info.GetTableName());
            if (!table) {
                return false;
            }
            info.SetTableName(table->Path);
            info.MutableTableId()->SetOwnerId(table->OwnerId);
            info.MutableTableId()->SetTableId(table->TableId);
            info.SetSchemaVersion(table->SchemaVersion);
        }
    }
    return ReplacePlanPaths(query, [&](const TString& value) {
        const auto* table = IsSlot(value) ? tables.FindSlot(value) : nullptr;
        return table ? &table->Path : nullptr;
    });
}

} // namespace

// Loads the bound tables, looks the plan up by their schema, checks the fixed tables of the plan and
// binds it. Any miss or mismatch compiles the query instead; a stale plan leaves the cache first.
class TGenericPlanner::TReuse : public TAsyncQueryResult {
public:
    TReuse(std::shared_ptr<TGenericPlanner> planner, TTableLoader loader, TString sql, TCompileTrace::TPtr trace,
            TPrepare prepare)
        : Planner(std::move(planner))
        , Loader(std::move(loader))
        , Sql(std::move(sql))
        , Trace(std::move(trace))
        , Prepare(std::move(prepare))
    {}

    bool HasResult() const override {
        return Prepared ? Prepared->HasResult() : Done;
    }

    TQueryResult GetResult() override {
        return Prepared ? Prepared->GetResult() : std::move(Result);
    }

    NThreading::TFuture<bool> Continue() override {
        if (Prepared) {
            return Prepared->Continue();
        }
        try {
            if (auto next = Step()) {
                return *next;
            }
        } catch (const std::bad_alloc&) {
            throw;
        } catch (const std::exception& e) {
            YQL_CLOG(DEBUG, ProviderKqp) << "Generic plan reuse failed: " << e.what();
        }
        Prepared = Prepare();
        return Prepared->Continue();
    }

private:
    template <class TFutures>
    static NThreading::TFuture<bool> NotFinished(const TFutures& futures) {
        return NThreading::WaitAll(futures).Apply([](const NThreading::TFuture<void>&) { return false; });
    }

    // The next wait, or nothing to compile the query.
    std::optional<NThreading::TFuture<bool>> Step() {
        const auto& settings = *Planner->Settings;
        switch (State) {
            case EState::Start: {
                for (const auto& [_, physical] : Planner->Bindings->Entries()) {
                    BoundLoads.push_back(Loader.Schema(physical));
                }
                State = EState::Bound;
                return NotFinished(BoundLoads);
            }
            case EState::Bound: {
                TLoadedTables loaded;
                for (const auto& future : BoundLoads) {
                    const auto& result = future.GetValue();
                    if (!result.Success() || !result.Metadata) {
                        return std::nullopt;
                    }
                    loaded.emplace(CanonizePath(result.Metadata->Name), result.Metadata.Get());
                }
                TString signature;
                if (!DescribeBindings(*Planner->Bindings, loaded, signature, Tables)) {
                    return std::nullopt;
                }
                Key.emplace(MakeKey(settings, Planner->LogicalText, signature));
                {
                    TCompileTraceScope scope(Trace.Get(), TCompileTraceLevels::Step, "Lookup generic plan");
                    Candidate = settings.Lookup(*Key, Sizes);
                }
                // An empty future elects this compilation to build the plan.
                if (!Candidate.Initialized()) {
                    return std::nullopt;
                }
                State = EState::Lookup;
                return Candidate.Apply([](const TGenericPlanFuture&) { return false; });
            }
            case EState::Lookup: {
                auto plan = Candidate.GetValue();
                // A build of another schema or size class can finish with a plan of its own.
                if (!plan || !(plan->Key == *Key) || !TGenericPlanTableStats::MayMatch(Sizes, plan->Sizes)) {
                    return std::nullopt;
                }
                if (!plan->FixedTables.empty()) {
                    const auto boundIds = Tables.PhysicalIds();
                    for (const auto& table : plan->FixedTables) {
                        if (boundIds.contains(TKikimrPathId(table.OwnerId, table.TableId))) {
                            // This binding can introduce a read-after-write dependency. Keep the plan for other bindings.
                            return std::nullopt;
                        }
                    }
                }
                Plan = std::move(plan);
                // Only the captured plan knows whether statistics influenced optimization.
                // Load them by PathId in parallel with checking the fixed tables.
                for (const auto& table : Plan->FixedTables) {
                    Checks.push_back(Loader.Schema(table.Path));
                }
                if (!Plan->Sizes.empty() && Sizes.empty()) {
                    for (const auto& table : BoundLoads) {
                        // Match the root and index order used by DescribeBindings.
                        const auto& meta = table.GetValue().Metadata;
                        Checks.push_back(Loader.Statistics(meta));
                        for (const auto& impl : meta->ImplTables) {
                            Checks.push_back(Loader.Statistics(impl));
                        }
                    }
                }
                State = EState::Validate;
                if (!Checks.empty()) {
                    return NotFinished(Checks);
                }
                [[fallthrough]];
            }
            case EState::Validate: {
                for (size_t i = 0; i < Plan->FixedTables.size(); ++i) {
                    const auto& result = Checks[i].GetValue();
                    if (!result.Success() || !result.Metadata) {
                        // A failed lookup says nothing about the validity of the cached plan.
                        return std::nullopt;
                    }
                    const auto& table = Plan->FixedTables[i];
                    if (!result.Metadata->DoesExist
                        || result.Metadata->PathId.OwnerId() != table.OwnerId || result.Metadata->PathId.TableId() != table.TableId
                        || result.Metadata->SchemaVersion != table.SchemaVersion) {
                        settings.Reject(*Plan);
                        return std::nullopt;
                    }
                }
                for (size_t i = Plan->FixedTables.size(); i < Checks.size(); ++i) {
                    const auto& result = Checks[i].GetValue();
                    if (!result.Success() || !result.Metadata || !AppendSize(*result.Metadata, Sizes)) {
                        return std::nullopt;
                    }
                }
                if (!TGenericPlanTableStats::Compatible(Sizes, Plan->Sizes)) {
                    // Join or start a build for this size class. Never retry a failed statistics request.
                    Checks.clear();
                    Candidate = settings.Lookup(*Key, Sizes);
                    if (!Candidate.Initialized()) {
                        return std::nullopt;
                    }
                    State = EState::Lookup;
                    return Candidate.Apply([](const TGenericPlanFuture&) { return false; });
                }
                auto prepared = std::make_unique<NKikimrKqp::TPreparedQuery>();
                if (!prepared->ParseFromString(Plan->PreparedQuery) || !BindTables(*prepared->MutablePhysicalQuery(), Tables)) {
                    settings.Reject(*Plan);
                    return std::nullopt;
                }
                auto& physical = *prepared->MutablePhysicalQuery();
                prepared->SetText(std::move(Sql));
                for (const auto& binding : physical.GetResultBindings()) {
                    Result.ResultSetsMeta.Add()->CopyFrom(binding.GetResultSetMeta());
                }
                Result.QueryPlan = physical.GetQueryPlan();
                Result.PreparingQuery = std::move(prepared);
                Result.SqlVersion = 1;
                Result.AllowCache = Plan->AllowCache;
                Result.CommandTagName = Plan->CommandTagName;
                Result.SetSuccess();
                Planner->Result.Reused = std::move(Plan);
                Done = true;
                return NThreading::MakeFuture(true);
            }
        }
        return std::nullopt;
    }

    enum class EState {
        Start,
        Bound,
        Lookup,
        Validate,
    };

    const std::shared_ptr<TGenericPlanner> Planner;
    const TTableLoader Loader;
    TString Sql;
    const TCompileTrace::TPtr Trace;
    const TPrepare Prepare;
    EState State = EState::Start;
    TVector<NThreading::TFuture<TMetadata>> BoundLoads;
    TVector<NThreading::TFuture<TMetadata>> Checks;
    TBoundTables Tables;
    TVector<TGenericPlanTableStats> Sizes;
    std::optional<TGenericPlanKey> Key;
    TGenericPlanFuture Candidate;
    TGenericPlanPtr Plan;
    TQueryResult Result;
    bool Done = false;
    TIntrusivePtr<TAsyncQueryResult> Prepared;
};

TIntrusivePtr<TGenericPlanner::TAsyncQueryResult> TGenericPlanner::ReuseOrPrepare(std::shared_ptr<TGenericPlanner> planner,
        TTableLoader loader, const TString& sql, TCompileTrace::TPtr trace,
        TPrepare prepare) {
    return MakeIntrusive<TReuse>(std::move(planner), std::move(loader), sql, std::move(trace), std::move(prepare));
}

void TGenericPlanner::SetProgram(const TExprNode::TPtr& program) {
    ProgramFits = program && !FindNode(program, [](const TExprNode::TPtr& node) {
        if (auto source = TMaybeNode<TCoDataSource>(node)) {
            return !source.Cast().Category().Ref().IsAtom({"kikimr", "config", "ydb"});
        }
        if (auto sink = TMaybeNode<TCoDataSink>(node)) {
            return !sink.Cast().Category().Ref().IsAtom({"kikimr", "result"});
        }
        return node->IsCallable({"EvaluateExpr", "EvaluateAtom", "EvaluateType"});
    });
}

void TGenericPlanner::CheckOptimizerInput(NOpt::TKqpOptimizeContext& opt, const TTypeAnnotationContext& types) {
    const auto& planner = opt.QueryCtx->GenericPlanner;
    if (!planner) {
        return;
    }
    const auto& user = opt.UserRequestContext;
    planner->InputFits = opt.Tables->HasTableSlots() && !(user && (user->IsStreamingQuery || user->StreamingDisposition))
        && !opt.OptimizerInput.PreCboGraph && !opt.OptimizerInput.PeepholeLookup && !opt.GetOverrideStatistics();
    // At level 3 and above large changes in estimates can change the best join strategy.
    planner->CompareStatistics = opt.Config->CostBasedOptimizationLevel.Get()
        .GetOrElse(opt.Config->GetDefaultCostBasedOptimizationLevel()) >= 3;
    planner->Types = &types;
}

void TGenericPlanner::Capture(const NKikimrKqp::TPreparedQuery& query, const TKikimrTablesData& tables, bool allowCache,
        const TMaybe<TString>& commandTagName) {
    if (!ProgramFits || !InputFits || query.GetPhysicalQuery().ViewInfosSize()) {
        return;
    }
    // The full proto includes diagnostics stripped below. Only count bytes that survive binding.
    size_t minBytes = LogicalText.size() + Settings->QueryContext.size();
    for (const auto& tx : query.GetPhysicalQuery().GetTransactions()) {
        for (const auto& stage : tx.GetStages()) {
            minBytes += stage.GetProgram().GetRaw().size();
            if (minBytes > TGenericPlan::MaxBytes) {
                return;
            }
        }
    }
    // Lookup runs before SQL translation, so it cannot tell which column statistics to request.
    // Skip plans built with column statistics. Statistics collected after capture still go unnoticed.
    if (CompareStatistics && Types && HasColumnStatistics(*Types)) {
        return;
    }
    TLoadedTables loaded;
    for (const auto& [_, desc] : tables.GetTables()) {
        if (desc.Metadata && !desc.Metadata->IsIndexImplTable) {
            loaded.emplace(CanonizePath(desc.Metadata->Name), desc.Metadata.Get());
        }
    }
    TBoundTables bound;
    TString signature;
    TVector<TGenericPlanTableStats> sizes;
    if (!DescribeBindings(*Bindings, loaded, signature, bound, CompareStatistics ? &sizes : nullptr)
        || minBytes + signature.size() > TGenericPlan::MaxBytes) {
        return;
    }

    const auto boundIds = bound.PhysicalIds();
    TVector<TGenericPlanFixedTable> fixed;
    THashSet<TString> fixedPaths;
    for (const auto& [key, desc] : tables.GetTables()) {
        const auto& meta = desc.Metadata;
        if (!meta) {
            continue;
        }
        if (boundIds.contains(meta->PathId)) {
            // A bound table read under its own path as well would follow the binding in the plan.
            if (!tables.IsBoundPath(key.second)) {
                return;
            }
            continue;
        }
        if (meta->IsIndexImplTable) {
            continue; // an index change moves the schema version of its table
        }
        if (!meta->DoesExist || meta->Temporary || !meta->SysView.empty()
            || (meta->Kind != EKikimrTableKind::Datashard && meta->Kind != EKikimrTableKind::Olap)) {
            return;
        }
        auto path = CanonizePath(meta->Name);
        if (fixedPaths.insert(path).second) {
            fixed.push_back({std::move(path), meta->PathId.OwnerId(), meta->PathId.TableId(), meta->SchemaVersion});
        }
    }

    auto stored = query;
    stored.ClearText();
    auto& physical = *stored.MutablePhysicalQuery();
    // Diagnostics name the tables of this request; a hit leaves them empty.
    physical.ClearQueryAst();
    physical.ClearQueryDiagnostics();
    for (auto& tx : *physical.MutableTransactions()) {
        for (auto& stage : *tx.MutableStages()) {
            stage.ClearProgramAst();
        }
    }
    if (!UnbindTables(physical, bound)) {
        return;
    }
    auto bytes = stored.SerializeAsString();
    for (const auto& [_, table] : bound.All()) {
        // A literal or an operand we do not rebind still names a table of this request.
        if (bytes.Contains(table.Path)) {
            return;
        }
    }
    auto plan = std::make_unique<TGenericPlan>(TGenericPlan{MakeKey(*Settings, LogicalText, signature), std::move(sizes),
        std::move(bytes), std::move(fixed), allowCache, commandTagName});
    if (plan->ByteSize() <= TGenericPlan::MaxBytes) {
        Result.Captured = std::move(plan);
    }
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

} // namespace NKikimr::NKqp
