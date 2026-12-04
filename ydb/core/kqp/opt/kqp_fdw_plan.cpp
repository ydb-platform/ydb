#include "kqp_fdw_plan.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/writer/json.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/host/kqp_transform.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/utils/log/log.h>
#include <util/generic/algorithm.h>
#include <util/stream/str.h>
#include <util/string/cast.h>
#include <util/string/subst.h>
#include <util/ysaveload.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYql;
using namespace NYql::NNodes;

// Only logical tables have numbered slots. An index is identified within its owning slot by name.
struct TTableBindings {
    struct TPhysicalTable {
        const TKikimrTableMetadata* Metadata;
        size_t Owner;
        TString IndexName;
        bool Fixed;
    };

    TVector<TIntrusivePtr<TKikimrTableMetadata>> Roots;
    THashMap<TString, TPhysicalTable> ByPath;
};

constexpr size_t MaxFdwGenericPlanBytes = 256 * 1024;

bool DescribeTable(const TKikimrTableMetadata& meta, bool fixed, bool immutable, bool compareStatistics,
        TStringOutput& out, TVector<TFdwTableSize>& sizes, TTypeAnnotationContext& types) {
    if (!meta.DoesExist || meta.Kind != EKikimrTableKind::Datashard || meta.TableType != ETableType::Table
        || meta.StoreType != EStoreType::Row || meta.Temporary || !meta.SysView.empty()
        || !meta.Attributes.empty() || meta.WritesToTableAreDisabled) {
        return false;
    }
    if (compareStatistics && !meta.MultiColumnStatistics.empty()) {
        return false;
    }
    auto stats = types.ColumnStatisticsByTableName.find(meta.Name);
    const auto* columnStats = compareStatistics && stats != types.ColumnStatisticsByTableName.end() ? stats->second.Get() : nullptr;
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

bool DescribeSlots(const TFdwPlanRequest& request, TKikimrSessionContext& session, const TString& cluster,
        TTableBindings& tables, TString& signature, TVector<TFdwTableSize>& sizes, TTypeAnnotationContext& types) {
    const auto& loaded = session.Tables().GetTables();
    // At level 3 and above large changes in estimates can change the best join strategy.
    const bool compareStatistics = session.Config().CostBasedOptimizationLevel.Get()
        .GetOrElse(session.Config().GetDefaultCostBasedOptimizationLevel()) >= 3;
    TStringOutput out(signature);
    for (const auto& path : request.Paths) {
        const auto it = FindIf(loaded, [&](const auto& entry) {
            return entry.first.first == cluster && CanonizePath(entry.first.second) == path;
        });
        if (it == loaded.end() || !it->second.Metadata) {
            return false;
        }
        const auto& root = *it->second.Metadata;
        if (CanonizePath(root.Name) != path || root.IsIndexImplTable || root.ImplTables.size() != root.Indexes.size()) {
            return false;
        }
        const size_t slot = tables.Roots.size();
        tables.Roots.push_back(it->second.Metadata);
        const bool fixed = !IsFdwTablePath(path);
        auto add = [&](const TKikimrTableMetadata& meta, const TString& indexName, const TString& loadedPath) {
            return tables.ByPath.emplace(meta.Name, TTableBindings::TPhysicalTable{&meta, slot, indexName, fixed}).second
                && DescribeTable(meta, fixed, session.Tables().IsTableImmutable(cluster, loadedPath),
                    compareStatistics, out, sizes, types);
        };
        if (!add(root, {}, it->first.second)) {
            return false;
        }
        ::Save(&out, root.Indexes.size());
        for (size_t i = 0; i < root.Indexes.size(); ++i) {
            const auto& index = root.Indexes[i];
            auto impl = root.ImplTables[i];
            if (!fixed) {
                using EType = TIndexDescription::EType;
                if ((index.Type != EType::GlobalSync && index.Type != EType::GlobalAsync && index.Type != EType::GlobalSyncUnique)
                    || index.State != TIndexDescription::EIndexState::Ready || !impl || impl->Next) {
                    return false;
                }
            }
            NKikimrKqp::TIndexDescriptionProto proto;
            index.ToMessage(&proto);
            if (!fixed) {
                proto.ClearPathOwnerId();
                proto.ClearLocalPathId();
                proto.ClearSchemaVersion();
            }
            ::Save(&out, TString(proto.SerializeAsString()));
            for (; impl; impl = impl->Next) {
                const auto* desc = loaded.FindPtr(std::make_pair(cluster, impl->Name));
                if (!desc || desc->Metadata.Get() != impl.Get() || !add(*impl, index.Name, impl->Name)) {
                    return false;
                }
            }
        }
    }
    return tables.ByPath.size() == loaded.size();
}

// Only FDW tables get slots. Keep every other KqpTable bound to its original path, ID and version.
TExprNode::TPtr NormalizeTables(TExprNode::TPtr graph, const TTableBindings& tables, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replace;
    THashSet<size_t> seen;
    bool valid = true;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("KqpTable")) {
            TKqpTable table(node);
            const auto* binding = tables.ByPath.FindPtr(table.Path().StringValue());
            if (binding && table.SysView().Value().empty()
                && table.PathId().Value() == binding->Metadata->PathId.ToString()
                && table.Version().Value() == ToString(binding->Metadata->SchemaVersion)) {
                if (!binding->Fixed) {
                    replace[node.Get()] = ctx.NewCallable(node->Pos(), "FdwTableSlot", {
                        ctx.NewAtom(node->Pos(), ToString(binding->Owner)), ctx.NewAtom(node->Pos(), binding->IndexName)});
                }
                seen.insert(binding->Owner);
                return false;
            }
            valid = false;
            return false;
        }
        if (node->IsAtom()) {
            for (const auto& [path, binding] : tables.ByPath) {
                if (!binding.Fixed && (node->Content().Contains(path)
                    || node->Content() == binding.Metadata->PathId.ToString())) {
                    valid = false;
                }
            }
        }
        return valid;
    });
    if (!valid || seen.size() != tables.Roots.size()) {
        return {};
    }
    return ctx.ReplaceNodes(std::move(graph), replace);
}

// Read operators expose the full Path and a display Table, lookups expose only a full Table.
bool TransformExplainTables(NJson::TJsonValue& value, const TTableBindings& tables, bool bind) {
    if (value.IsArray()) {
        for (auto& child : value.GetArraySafe()) {
            if (!TransformExplainTables(child, tables, bind)) {
                return false;
            }
        }
    } else if (value.IsMap()) {
        const bool read = value.Has("Path") && value.Has("Table");
        if (value.Has("Table")) {
            auto& field = value[read ? "Path" : "Table"];
            if (bind && field.IsArray()) {
                const auto& slot = field.GetArraySafe();
                const auto& root = tables.Roots.at(slot.at(0).GetUIntegerSafe());
                const auto& index = slot.at(1).GetStringSafe();
                const auto meta = index.empty() ? root : root->GetIndex(index).first;
                field = meta->Name;
                if (read) {
                    value["Table"] = meta->Name.substr(root->Name.rfind('/') + 1);
                }
            } else if (!bind && field.IsString()) {
                const auto* table = tables.ByPath.FindPtr(field.GetStringSafe());
                if (table && !table->Fixed) {
                    if (read) {
                        const auto& root = tables.Roots.at(table->Owner);
                        if (value["Table"] != table->Metadata->Name.substr(root->Name.rfind('/') + 1)) {
                            return false;
                        }
                        value["Table"] = NJson::TJsonValue(NJson::JSON_NULL);
                    }
                    field = NJson::TJsonValue(NJson::JSON_ARRAY);
                    field.AppendValue(static_cast<ui64>(table->Owner));
                    field.AppendValue(table->IndexName);
                }
            }
        }
        for (auto& [_, child] : value.GetMapSafe()) {
            if (!TransformExplainTables(child, tables, bind)) {
                return false;
            }
        }
    }
    return true;
}

TExprNode::TPtr BindFdwGenericPlan(const TFdwGenericPlan& plan, const TTableBindings& tables, const TVector<TPositionHandle>& inputPositions,
        TPositionHandle pos, TExprContext& ctx) {
    TVector<TPositionHandle> positions;
    positions.reserve(plan.PositionAnchors.size());
    for (ui32 anchor : plan.PositionAnchors) {
        positions.push_back(inputPositions.at(anchor));
    }
    auto graph = DeserializeGraph(pos, plan.Graph, ctx, positions);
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

} // namespace

bool BuildFdwPlanKey(TKikimrQueryContext& query, const TKiDataQueryBlocks& blocks, TExprContext& ctx) {
    auto normalized = NormalizeFdwProgram(query, blocks, ctx);
    if (!normalized) {
        return false;
    }
    auto key = SerializeGraph(*normalized, ctx);
    if (key.size() > 65536) {
        YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: YQL key exceeds 64 KiB";
        return false;
    }
    auto& request = query.FdwPlan;
    request->SourcePositions.clear();
    request->SourcePositions.push_back(TPositionHandle{});
    VisitExpr(normalized, [&](const TExprNode::TPtr& node) {
        request->SourcePositions.push_back(node->Pos());
        return true;
    });
    request->Key = std::move(key);
    return true;
}

TAutoPtr<NYql::IGraphTransformer> CreateKqpBindFdwSlotsTransformer(TIntrusivePtr<TKikimrSessionContext> session, TKqlTransformContext* newRbo) {
    return CreateSinglePassFunctorTransformer([session, newRbo](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        auto& tables = session->Tables();
        if (!tables.HasFdwSlots()) {
            return IGraphTransformer::TStatus::Ok;
        }
        tables.BindFdwSlots();
        TNodeOnNodeOwnedMap replace;
        VisitExpr(input, [&](const TExprNode::TPtr& node) {
            if (node->IsAtom()) {
                const auto real = tables.ResolveFdwSlotPath(node->Content());
                if (real != node->Content()) {
                    replace[node.Get()] = ctx.NewAtom(node->Pos(), real, node->Flags());
                }
            }
            return true;
        });
        if (!replace.empty()) {
            output = ctx.ReplaceNodes(TExprNode::TPtr(input), replace);
        }
        // The new optimizer has built its explain plan already, with slot names in it.
        if (newRbo && newRbo->PlanJson) {
            auto plan = NJson::WriteJson(&*newRbo->PlanJson, false);
            const auto& poolNames = session->Query().FdwPlan->PoolNames;
            for (size_t slot = 0; slot < poolNames.size(); ++slot) {
                SubstGlobal(plan, FdwSlotName(slot), poolNames[slot]);
            }
            NJson::TJsonValue bound;
            if (NJson::ReadJsonTree(plan, &bound)) {
                newRbo->PlanJson = std::move(bound);
            }
        }
        return IGraphTransformer::TStatus::Ok;
    }).Release();
}

TAutoPtr<NYql::IGraphTransformer> WrapFdwPlanOptimizer(TAutoPtr<NYql::IGraphTransformer> optimizer, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
        TIntrusivePtr<TKikimrSessionContext> session, const TString& cluster, TTypeAnnotationContext& types,
        TKqlTransformContext* newRbo) {
    auto request = session->Query().FdwPlan;
    struct TSlotState {
        TTableBindings Tables;
        TVector<TFdwTableSize> Sizes;
        std::optional<TFdwGenericPlanKey> Key;
        TVector<TPositionHandle> InputPositions;
    };
    auto state = std::make_shared<TSlotState>();
    auto choose = [request, state, session, cluster, &types, newRbo](const TExprNode::TPtr& input, TExprContext& ctx) {
        request->Candidate.reset();
        request->Captured.reset();
        request->Reused = false;
        state->Tables = {};
        state->Sizes.clear();
        TString schemas;
        state->Key.reset();
        state->InputPositions.clear();
        if (!DescribeSlots(*request, *session, cluster, state->Tables, schemas, state->Sizes, types)) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: unsupported table metadata";
            return false;
        }
        // Earlier passes may have folded input expressions. Reuse only the same optimizer input.
        auto normalized = NormalizeTables(input, state->Tables, ctx);
        if (!normalized) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: optimizer input has an unrecognized table reference";
            return false;
        }
        // Equal serialized DAGs have the same preorder. Keep source locations from this request.
        state->InputPositions = request->SourcePositions;
        VisitExpr(normalized, [&](const TExprNode::TPtr& node) {
            state->InputPositions.push_back(node->Pos());
            return true;
        });
        const auto inputGraph = SerializeGraph(*normalized, ctx);
        if (inputGraph.empty() || inputGraph.size() + schemas.size() > MaxFdwGenericPlanBytes) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: unsupported or oversized optimizer input";
            return false;
        }
        TString key;
        TStringOutput out(key);
        ::SaveMany(&out, newRbo != nullptr, request->Key, inputGraph, schemas);
        state->Key.emplace(request->QueryContext, request->DisablePgCompatibility, request->ConfigGeneration, std::move(key));
        if (!request->Lookup) {
            return false;
        }
        request->Candidate = request->Lookup(*state->Key, state->Sizes);
        if (!request->Candidate) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan miss: no compatible entry for this query shape and schema";
        }
        return bool(request->Candidate);
    };
    auto bind = CreateSinglePassFunctorTransformer([request, state, newRbo](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = BindFdwGenericPlan(*request->Candidate, state->Tables, state->InputPositions, input->Pos(), ctx);
        request->Reused = true;
        if (output && newRbo) {
            NJson::TJsonValue plan;
            if (!NJson::ReadJsonTree(request->Candidate->ExplainJson, &plan)
                || !TransformExplainTables(plan, state->Tables, true)) {
                return IGraphTransformer::TStatus::Error;
            }
            newRbo->PlanJson = std::move(plan);
        }
        return output ? IGraphTransformer::TStatus::Ok : IGraphTransformer::TStatus::Error;
    });
    auto capture = CreateSinglePassFunctorTransformer([request, state, newRbo](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        if (state->Key) {
            auto normalized = NormalizeTables(input, state->Tables, ctx);
            if (normalized) {
                // AppendPosition interns equal positions in a deque, so their addresses stay stable.
                THashMap<const TPosition*, ui32> anchors;
                for (ui32 i = 0; i < state->InputPositions.size(); ++i) {
                    anchors.try_emplace(&ctx.GetPosition(state->InputPositions[i]), i);
                }
                TVector<ui32> positions;
                bool mapped = true;
                VisitExpr(normalized, [&](const TExprNode::TPtr& node) {
                    if (const auto* anchor = anchors.FindPtr(&ctx.GetPosition(node->Pos()))) {
                        positions.push_back(*anchor);
                    } else {
                        mapped = false;
                    }
                    return mapped;
                });
                if (mapped) {
                    auto graph = SerializeGraph(*normalized, ctx);
                    TString explainJson;
                    if (newRbo) {
                        if (!newRbo->PlanJson || newRbo->CacheOutput.CacheSnapshot || !newRbo->CacheOutput.NewPeephole.empty()) {
                            return IGraphTransformer::TStatus::Ok;
                        }
                        auto plan = *newRbo->PlanJson;
                        if (!TransformExplainTables(plan, state->Tables, false)) {
                            return IGraphTransformer::TStatus::Ok;
                        }
                        NJsonWriter::TBuf writer;
                        writer.WriteJsonValue(&plan, false, PREC_NDIGITS, 17);
                        explainJson = writer.Str();
                    }
                    if (graph.size() + explainJson.size() + positions.size() * sizeof(ui32) <= MaxFdwGenericPlanBytes) {
                        request->Captured = std::make_shared<TFdwGenericPlan>(TFdwGenericPlan{
                            *state->Key, std::move(graph), state->Sizes, std::move(positions), std::move(explainJson)});
                    }
                } else {
                    YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: unmapped optimizer source position";
                }
            }
        }
        return IGraphTransformer::TStatus::Ok;
    });
    auto cold = CreateCompositeGraphTransformer({
        TTransformStage(optimizer, "Optimize", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(capture.Release(), "CaptureFdwPlan", TIssuesIds::DEFAULT_ERROR)
    }, false);
    return CreateChoiceGraphTransformer(choose,
        TTransformStage(CreateCompositeGraphTransformer({
            TTransformStage(bind.Release(), "BindFdwPlan", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(annotateBoundPlan.Release(), "AnnotateBoundFdwPlan", TIssuesIds::DEFAULT_ERROR)
        }, false), "ReuseFdwPlan", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(cold, "OptimizeAndCapture", TIssuesIds::DEFAULT_ERROR));
}

} // namespace NKikimr::NKqp
