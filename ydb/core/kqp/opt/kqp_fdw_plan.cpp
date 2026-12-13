#include "kqp_fdw_plan.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/kqp/host/kqp_transform.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/utils/log/log.h>
#include <util/generic/algorithm.h>
#include <util/stream/str.h>

#include <algorithm>
#include <functional>
#include <memory>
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
};

bool DescribeTable(const TKikimrTableMetadata& meta, bool fixed, bool immutable, bool compareStatistics,
        TStringOutput& out, TVector<TFdwTableSize>& sizes, const TTypeAnnotationContext* types) {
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

// Describes a bound table with its indexes. Called by the compiler for its slots and by the session
// actor for a plan found by text, so both must see the same bytes for the same table shape.
bool DescribeBoundTableImpl(const TKikimrTableMetadata& root, bool compareStatistics, const TTypeAnnotationContext* types,
        TStringOutput& out, TVector<TFdwTableSize>& sizes, const std::function<bool(const TKikimrTableMetadata&, const TString&)>& onTable) {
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

} // namespace

bool DescribeBoundTable(const TKikimrTableMetadata& root, bool compareStatistics, TStringOutput& out, TVector<TFdwTableSize>& sizes) {
    return DescribeBoundTableImpl(root, compareStatistics, nullptr, out, sizes, [](const TKikimrTableMetadata&, const TString&) { return true; });
}

namespace {

// Bound tables first, in the order of their logical names, then the fixed ones by path: the session
// actor computes the bound part without knowing which fixed tables the query reads.
bool DescribeSlots(const TFdwPlanRequest& request, TKikimrSessionContext& session, const TString& cluster,
        TSlotTables& tables, TString& boundSignature, TString& fixedSignature, TVector<TFdwFixedTable>& fixedTables,
        TVector<TFdwTableSize>& sizes, TTypeAnnotationContext& types) {
    const auto& loaded = session.Tables().GetTables();
    // At level 3 and above large changes in estimates can change the best join strategy.
    const bool compareStatistics = session.Config().CostBasedOptimizationLevel.Get()
        .GetOrElse(session.Config().GetDefaultCostBasedOptimizationLevel()) >= 3;
    TVector<TString> bound, fixed;
    for (const auto& path : request.Paths) {
        (session.Tables().ResolveFdwSlotPath(path) == path ? fixed : bound).push_back(path);
    }
    // Logical names sort the same way as the slot paths, which share one prefix.
    std::sort(bound.begin(), bound.end());
    std::sort(fixed.begin(), fixed.end());
    TStringOutput boundOut(boundSignature);
    TStringOutput fixedOut(fixedSignature);
    THashSet<TString> physicalIds;
    const auto find = [&](const TString& path) {
        const auto it = FindIf(loaded, [&](const auto& entry) {
            return entry.first.first == cluster && CanonizePath(entry.first.second) == path;
        });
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
            // Two differently spelled slots can resolve to the same table in just one request.
            const auto real = session.Tables().ResolveFdwSlotPath(meta.Name);
            tables.SlotByRealPath.emplace(real, meta.Name);
            return physicalIds.insert(meta.PathId.ToString()).second
                && tables.ByPath.emplace(meta.Name, TSlotTables::TPhysicalTable{&meta, slot, indexName, real, false, meta.Name}).second;
        };
        if (!DescribeBoundTableImpl(*it->second.Metadata, compareStatistics, &types, boundOut, sizes, record)) {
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
            fixedTables.push_back({CanonizePath(meta.Name), meta.PathId.OwnerId(), meta.PathId.TableId(), meta.SchemaVersion});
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

// Only FDW tables get slots. Keep every other KqpTable bound to its original path, ID and version.
TExprNode::TPtr NormalizeTables(TExprNode::TPtr graph, const TSlotTables& tables, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replace;
    bool valid = true;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("KqpTable")) {
            TKqpTable table(node);
            const auto* binding = tables.Find(table.Path().StringValue());
            if (binding && table.SysView().Value().empty()
                && table.PathId().Value() == binding->Metadata->PathId.ToString()
                && table.Version().Value() == ToString(binding->Metadata->SchemaVersion)) {
                if (!binding->Fixed) {
                    replace[node.Get()] = ctx.NewCallable(node->Pos(), "FdwTableSlot", {
                        ctx.NewAtom(node->Pos(), ToString(binding->Owner)), ctx.NewAtom(node->Pos(), binding->IndexName)});
                }
                return false;
            }
            valid = false;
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

TExprNode::TPtr BindFdwGenericPlan(const TFdwGenericPlan& plan, const TSlotTables& tables, TPositionHandle pos, TExprContext& ctx) {
    auto graph = DeserializeGraph(pos, plan.Graph, ctx);
    if (!graph) {
        return {};
    }
    TNodeOnNodeOwnedMap replace;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("FdwTableSlot")) {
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

class TFdwPlanLookupTransformer final : public TGraphTransformerBase {
public:
    using TLookup = std::function<TFdwPlanFuture(const TExprNode::TPtr&, TExprContext&)>;

    TFdwPlanLookupTransformer(std::shared_ptr<TFdwPlanRequest> request, TLookup lookup)
        : Request(std::move(request))
        , Lookup(std::move(lookup))
    {}

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) override {
        output = input;
        if (LookedUp) {
            return TStatus::Ok;
        }
        LookedUp = true;
        Pending = Lookup(input, ctx);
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
        Request->Candidate = Pending.GetValue();
        Pending = {};
        return TStatus::Ok;
    }

    void Rewind() override {
        LookedUp = false;
        Pending = {};
    }

private:
    std::shared_ptr<TFdwPlanRequest> Request;
    TLookup Lookup;
    TFdwPlanFuture Pending;
    bool LookedUp = false;
};

} // namespace

bool BuildFdwPlanKey(TKikimrQueryContext& query, const TKiDataQueryBlocks& blocks, TExprContext& ctx) {
    // The translator already saw slot names, including in implicit aliases.
    auto program = std::move(query.FdwPlanProgram);
    if (!program) {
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
    Y_UNUSED(ctx);
    // The text below the bindings line identifies the program: the translator is deterministic, and
    // the bindings line stands alone, so it moves no source positions that MiniKQL may embed.
    query.FdwPlan->Paths = std::move(paths);
    return true;
}

TAutoPtr<NYql::IGraphTransformer> CreateKqpBindFdwSlotsTransformer(TIntrusivePtr<TKikimrSessionContext> session) {
    return CreateSinglePassFunctorTransformer([session](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        auto& tables = session->Tables();
        if (!tables.HasFdwSlots()) {
            return IGraphTransformer::TStatus::Ok;
        }
        tables.BindFdwSlots();
        TNodeOnNodeOwnedMap replace;
        VisitExpr(input, [&](const TExprNode::TPtr& node) {
            if (const auto table = TMaybeNode<TKqpTable>(node)) {
                const auto path = table.Cast().Path();
                const auto real = tables.ResolveFdwSlotPath(path.Value());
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

bool BindFdwPlanOutsideCompiler(const TFdwGenericPlan& plan, const TTableBindings& bindings, const TFdwLoadedTables& loaded,
        bool compareStatistics, NKikimrKqp::TPreparedQuery& prepared, TString& reason) {
    // The bound tables, in the order of their logical names, must describe the same bytes as the plan.
    TString signature;
    TStringOutput out(signature);
    TVector<TFdwTableSize> sizes;
    // The compiler refuses a plan whose tables share a physical table (DescribeSlots); so does the bind.
    THashSet<TString> physicalIds;
    for (const auto& [logical, physicalPath] : bindings.Entries()) {
        const auto* meta = loaded.FindPtr(CanonizePath(physicalPath));
        if (!meta || !*meta || !(*meta)->DoesExist) {
            reason = TStringBuilder() << "no metadata for " << physicalPath;
            return false;
        }
        if (!physicalIds.insert((*meta)->PathId.ToString()).second) {
            reason = TStringBuilder() << "table bound twice: " << physicalPath;
            return false;
        }
        ::Save(&out, logical);
        if (!DescribeBoundTable(**meta, compareStatistics, out, sizes)) {
            reason = TStringBuilder() << "unsupported table " << physicalPath;
            return false;
        }
    }
    if (signature != plan.BoundSignature) {
        reason = "schema differs";
        return false;
    }
    // Sizes of the bound tables come first; the fixed tables are the same objects as before.
    if (sizes.size() > plan.Sizes.size()
        || !std::equal(sizes.begin(), sizes.end(), plan.Sizes.begin(), [](const TFdwTableSize& a, const TFdwTableSize& b) { return a.Fits(b); })) {
        reason = "sizes differ";
        return false;
    }
    THashMap<TString, const TFdwFixedTable*> fixed;
    for (const auto& table : plan.FixedTables) {
        const auto* meta = loaded.FindPtr(table.Path);
        if (!meta || !*meta || (*meta)->PathId.OwnerId() != table.OwnerId || (*meta)->PathId.TableId() != table.TableId
            || (*meta)->SchemaVersion != table.SchemaVersion) {
            reason = TStringBuilder() << "fixed table changed: " << table.Path;
            return false;
        }
        if (!physicalIds.insert((*meta)->PathId.ToString()).second) {
            reason = TStringBuilder() << "fixed table is also bound: " << table.Path;
            return false;
        }
        fixed.emplace(table.Path, &table);
    }
    if (!prepared.ParseFromString(plan.PreparedQuery)) {
        reason = "plan does not parse";
        return false;
    }
    auto& physical = *prepared.MutablePhysicalQuery();
    // Physical tables of the plan are named by slot path; their metadata is found by the physical path.
    TVector<std::unique_ptr<TSlotTables::TPhysicalTable>> refs;
    THashMap<TString, const TSlotTables::TPhysicalTable*> byPath;
    const auto find = [&](TStringBuf path) -> const TSlotTables::TPhysicalTable* {
        if (const auto* known = byPath.FindPtr(path)) {
            return *known;
        }
        const bool bound = bindings.IsBound(path);
        const auto real = bound ? bindings.Resolve(path) : TString(path);
        const auto* meta = loaded.FindPtr(CanonizePath(real));
        if (!meta || !*meta || (!bound && !fixed.contains(CanonizePath(real)))) {
            return nullptr;
        }
        refs.push_back(std::make_unique<TSlotTables::TPhysicalTable>(
            TSlotTables::TPhysicalTable{meta->Get(), 0, {}, real, !bound, TString(path)}));
        return byPath.emplace(TString(path), refs.back().get()).first->second;
    };
    if (!BindPhysicalTables(physical, find, /*bind=*/true)) {
        reason = "plan names a table outside the bindings";
        return false;
    }
    physical.ClearTableInfos();
    for (auto& op : *physical.MutableTableOps()) {
        const auto* ref = find(op.GetTable());
        if (!ref) {
            reason = TStringBuilder() << "operation on an unknown table " << op.GetTable();
            return false;
        }
        // The operation names the table the way its info does: by the loaded metadata.
        op.SetTable(ref->Metadata->Name);
        TKikimrTableDescription desc;
        desc.Metadata = TKikimrTableMetadataPtr(const_cast<TKikimrTableMetadata*>(ref->Metadata));
        TableDescriptionToTableInfo(desc, static_cast<TYdbOperation>(op.GetOperation()), *physical.MutableTableInfos());
    }
    // Public result names and diagnostic texts speak about the physical tables.
    const auto render = [&](TString* text) {
        if (text->Contains(TTableBindings::Stem)) {
            *text = bindings.Render(*text);
        }
    };
    for (auto& binding : *physical.MutableResultBindings()) {
        for (auto& column : *binding.MutableResultSetMeta()->Mutablecolumns()) {
            render(column.Mutablename());
        }
    }
    render(physical.MutableQueryAst());
    render(physical.MutableQueryPlan());
    for (auto& tx : *physical.MutableTransactions()) {
        render(tx.MutablePlan());
    }
    return true;
}

TAutoPtr<NYql::IGraphTransformer> WrapFdwPhysicalPlan(TAutoPtr<NYql::IGraphTransformer> prepare, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
        TIntrusivePtr<TKikimrSessionContext> session, const TString& cluster, TTypeAnnotationContext& types,
        TKqlTransformContext& transform, bool newRbo) {
    auto request = session->Query().FdwPlan;
    struct TSlotState {
        TSlotTables Tables;
        TVector<TFdwTableSize> Sizes;
        TString BoundSignature;
        TVector<TFdwFixedTable> FixedTables;
        std::optional<TFdwGenericPlanKey> Key;
        std::optional<TFdwGenericPlanKey> TextKey;
    };
    auto state = std::make_shared<TSlotState>();
    auto lookup = [request, state, session, cluster, &types, newRbo](const TExprNode::TPtr& input, TExprContext& ctx) -> TFdwPlanFuture {
        request->Candidate.reset();
        request->Captured.reset();
        request->Reused = false;
        state->Tables = {};
        state->Sizes.clear();
        state->BoundSignature.clear();
        state->FixedTables.clear();
        TString fixedSignature;
        state->Key.reset();
        state->TextKey.reset();
        if (!DescribeSlots(*request, *session, cluster, state->Tables, state->BoundSignature, fixedSignature, state->FixedTables, state->Sizes, types)) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: unsupported table metadata";
            return {};
        }
        // Earlier passes may have folded input expressions. Reuse only the same optimizer input.
        if (!NormalizeTables(input, state->Tables, ctx)) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: optimizer input has an unrecognized table reference";
            return {};
        }
        state->TextKey.emplace(request->QueryContext, request->DisablePgCompatibility, request->ConfigGeneration,
            MakeFdwTextKey(newRbo, request->LogicalText));
        TString key;
        TStringOutput out(key);
        ::SaveMany(&out, newRbo, request->LogicalText, state->BoundSignature, fixedSignature);
        state->Key.emplace(request->QueryContext, request->DisablePgCompatibility, request->ConfigGeneration, std::move(key));
        if (!request->Lookup) {
            return {};
        }
        TCompileTraceScope trace(session->Query().CompileTrace.Get(), TCompileTraceLevels::Step, "Lookup FDW plan");
        auto result = request->Lookup(*state->Key, state->Sizes);
        trace.SetSuccess(true);
        return result;
    };
    auto bind = CreateSinglePassFunctorTransformer([request, state, session, cluster, &transform, newRbo](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        request->Reused = true;
        session->Tables().BindFdwSlots();
        auto& prepared = *transform.QueryCtx->PreparingQuery;
        auto& physical = *prepared.MutablePhysicalQuery();
        NKikimrKqp::TPreparedQuery stored;
        if (!stored.ParseFromString(request->Candidate->PreparedQuery)) {
            return IGraphTransformer::TStatus::Error;
        }
        physical = std::move(*stored.MutablePhysicalQuery());
        if (!BindPhysicalTables(physical, state->Tables, true)) {
            return IGraphTransformer::TStatus::Error;
        }
        // The stored operations name slots; the compiler describes the tables of this request itself.
        physical.ClearTableOps();
        physical.ClearTableInfos();
        for (const auto& block : *transform.DataQueryBlocks) {
            FillQueryTableAccess(block, cluster, session->Tables(), physical, ctx);
        }
        prepared.SetVersion(NKikimrKqp::TPreparedQuery::VERSION_PHYSICAL_V1);
        output = BindFdwGenericPlan(*request->Candidate, state->Tables, input->Pos(), ctx);
        if (output && newRbo) {
            NJson::TJsonValue plan;
            if (!NJson::ReadJsonTree(request->Candidate->ExplainJson, &plan)) {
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
    auto capture = CreateSinglePassFunctorTransformer([request, state, &transform, newRbo](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        if (!state->Key || !transform.ExplainTransformerInput || transform.CacheOutput.CacheSnapshot || !transform.CacheOutput.NewPeephole.empty()) {
            return IGraphTransformer::TStatus::Ok;
        }
        const auto& compiled = transform.QueryCtx->PreparingQuery->GetPhysicalQuery();
        if (compiled.ByteSizeLong() > TFdwGenericPlan::MaxBytes) {
            return IGraphTransformer::TStatus::Ok;
        }
        auto graphs = ctx.NewList(input->Pos(), {input, transform.ExplainTransformerInput});
        auto normalized = NormalizeTables(graphs, state->Tables, ctx);
        if (!normalized) {
            return IGraphTransformer::TStatus::Ok;
        }
        auto plan = std::make_shared<TFdwGenericPlan>(TFdwGenericPlan{*state->Key, *state->TextKey, state->BoundSignature,
            state->FixedTables, SerializeGraph(*normalized, ctx, TSerializedExprGraphComponents::Positions), state->Sizes, {}, {}});
        NKqpProto::TKqpPhyQuery physical(compiled);
        // Operations keep their slot names; the table infos are rebuilt from the bound metadata.
        for (auto& op : *physical.MutableTableOps()) {
            if (const auto* slot = state->Tables.SlotByRealPath.FindPtr(op.GetTable())) {
                op.SetTable(*slot);
            }
        }
        physical.ClearTableInfos();
        for (auto& tx : *physical.MutableTransactions()) {
            for (auto& stage : *tx.MutableStages()) {
                stage.ClearProgramAst();
            }
        }
        if (!BindPhysicalTables(physical, state->Tables, false)) {
            return IGraphTransformer::TStatus::Ok;
        }
        // The parameter descriptions travel with the plan: a session binds it without the compiler.
        NKikimrKqp::TPreparedQuery stored;
        stored.SetVersion(NKikimrKqp::TPreparedQuery::VERSION_PHYSICAL_V1);
        *stored.MutableParameters() = transform.QueryCtx->PreparingQuery->GetParameters();
        *stored.MutablePhysicalQuery() = std::move(physical);
        plan->PreparedQuery = stored.SerializeAsString();
        if (newRbo) {
            if (!transform.PlanJson) {
                return IGraphTransformer::TStatus::Ok;
            }
            NJsonWriter::TBuf writer;
            writer.WriteJsonValue(&*transform.PlanJson, false, PREC_NDIGITS, 17);
            plan->ExplainJson = writer.Str();
        }
        if (plan->ByteSize() <= TFdwGenericPlan::MaxBytes) {
            request->Captured = std::move(plan);
        }
        return IGraphTransformer::TStatus::Ok;
    });
    auto reuseOrPrepare = CreateChoiceGraphTransformer([request](const TExprNode::TPtr&, TExprContext&) {
        return request->Candidate != nullptr;
    },
        TTransformStage(CreateCompositeGraphTransformer({
            TTransformStage(bind.Release(), "BindFdwPhysicalPlan", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(annotateBoundPlan, "AnnotateFdwExplainGraphs", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(finish.Release(), "RestoreFdwExplainGraphs", TIssuesIds::DEFAULT_ERROR)
        }, false), "ReuseFdwPhysicalPlan", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(CreateCompositeGraphTransformer({
            TTransformStage(prepare, "PreparePhysicalQuery", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(capture.Release(), "CaptureFdwPhysicalPlan", TIssuesIds::DEFAULT_ERROR)
        }, false), "PrepareAndCapture", TIssuesIds::DEFAULT_ERROR));
    return CreateCompositeGraphTransformer({
        TTransformStage(new TFdwPlanLookupTransformer(request, std::move(lookup)), "LookupFdwPhysicalPlan", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(reuseOrPrepare, "ReuseOrPrepareFdwPlan", TIssuesIds::DEFAULT_ERROR)
    }, false);
}

} // namespace NKikimr::NKqp
