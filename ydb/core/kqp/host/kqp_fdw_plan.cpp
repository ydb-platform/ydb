#include "kqp_fdw_plan.h"

#include <ydb/core/base/path.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <yql/essentials/ast/serialize/yql_expr_serialize.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/utils/log/log.h>
#include <util/generic/algorithm.h>
#include <util/generic/guid.h>
#include <util/stream/str.h>
#include <util/string/ascii.h>
#include <util/string/cast.h>
#include <util/ysaveload.h>

#include <chrono>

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
    };

    TVector<TIntrusivePtr<TKikimrTableMetadata>> Roots;
    THashMap<TString, TPhysicalTable> ByPath;
};
constexpr size_t MaxFdwGenericPlanBytes = 256 * 1024;

TString SerializeFdwGraph(const TExprNode& node, TExprContext& ctx, TStringBuf phase) {
    if (!YQL_CLOG_ACTIVE(DEBUG, ProviderKqp)) {
        return SerializeGraph(node, ctx);
    }
    const auto start = std::chrono::steady_clock::now();
    auto bytes = SerializeGraph(node, ctx);
    YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan serialization " << phase
        << " bytes=" << bytes.size() << " us=" << std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
    return bytes;
}

// PostgreSQL FDW uses _temp/_pool_<number> for local pools and _temp/_pool_<UUIDv4> for shared pools.
// A matching name only admits a table access to generic plan lookup. DescribeSlots checks the actual table metadata.
bool IsFdwTablePath(TStringBuf path) {
    const auto name = path.RNextTok('/');
    if (path.RNextTok('/') != "_temp" || !name.StartsWith("_pool_")) {
        return false;
    }
    const auto id = name.SubStr(6);
    if (!id.empty() && AllOf(id, [](char c) { return IsAsciiDigit(c); })) {
        return true;
    }
    TGUID uuid;
    return id.size() == 36 && id[8] == '-' && id[13] == '-' && id[18] == '-' && id[23] == '-' &&
        id[14] == '4' && TStringBuf("89abAB").Contains(id[19]) && GetUuid(id, uuid);
}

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
            return tables.ByPath.emplace(meta.Name, TTableBindings::TPhysicalTable{&meta, slot, indexName}).second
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
            if (fixed) {
                NKikimrKqp::TIndexDescriptionProto proto;
                index.ToMessage(&proto);
                ::Save(&out, TString(proto.SerializeAsString()));
            } else {
                using EType = TIndexDescription::EType;
                if ((index.Type != EType::GlobalSync && index.Type != EType::GlobalAsync && index.Type != EType::GlobalSyncUnique)
                    || index.State != TIndexDescription::EIndexState::Ready || !impl || impl->Next) {
                    return false;
                }
                ::SaveMany(&out, index.Name, index.Type, index.State, index.KeyColumns, index.DataColumns);
            }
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
                if (IsFdwTablePath(tables.Roots[binding->Owner]->Name)) {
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
                if (IsFdwTablePath(tables.Roots[binding.Owner]->Name) && (node->Content().Contains(path)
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

bool BuildFdwPlanKey(TKikimrQueryContext& query, TExprContext& ctx) {
    auto root = std::move(query.FdwPlanProgram);
    auto tableKeys = std::move(query.FdwTableKeys);
    if (!root || tableKeys.empty()) {
        return false;
    }
    TVector<TString> paths;
    TNodeOnNodeOwnedMap keys;
    THashMap<TString, size_t> tableIndexes;
    size_t results = 0;
    size_t writes = 0;
    bool eligible = true;
    VisitExpr(root, [&](const TExprNode::TPtr&) { return eligible; }, [&](const TExprNode::TPtr& node) {
        if (!eligible) {
            return false;
        }
        if (node->IsCallable("Write!") && node->ChildrenSize() == 5 && node->Child(1)->IsCallable("DataSink")
            && node->Child(1)->ChildrenSize() == 1 && node->Child(1)->Head().IsAtom("result")) {
            eligible = ++results == 1;
        } else if (node->IsCallable({"Read!", "Write!"})) {
            if (node->IsCallable("Write!") && ++writes > 1) {
                eligible = false;
                return false;
            }
            // The YQL provider records keys after resolving the corresponding table access.
            const auto* key = node->Child(2);
            const auto* resolvedPath = tableKeys.FindPtr(key->UniqueId());
            if (!resolvedPath) {
                eligible = false;
                return false;
            }
            auto path = CanonizePath(*resolvedPath);
            const auto [it, inserted] = tableIndexes.emplace(path, paths.size());
            if (inserted) {
                paths.push_back(path);
            }
            if (IsFdwTablePath(path)) {
                // Keep the remaining provider key tags, including VIEW and PRIMARY VIEW.
                auto slot = ctx.NewCallable(key->Pos(), "FdwTableSlot",
                    {ctx.NewAtom(key->Pos(), ExtractParent(path)), ctx.NewAtom(key->Pos(), ToString(it->second))});
                keys[key] = ctx.ChangeChild(*key, 0, std::move(slot));
            }
        } else if (node->IsCallable({"EvaluateExpr", "EvaluateAtom", "EvaluateType"})) {
            eligible = false;
        }
        return eligible;
    });
    if (!eligible || keys.empty() || results + writes != 1) {
        YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: expected static table references and a single result or DML statement";
        return false;
    }
    // The full translated program keeps predicates, literals, parameters and Configure! settings in the key.
    auto normalized = ctx.ReplaceNodes(TExprNode::TPtr(root), keys);
    auto key = SerializeFdwGraph(*normalized, ctx, "program");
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
    request->Paths = std::move(paths);
    return true;
}

TAutoPtr<NYql::IGraphTransformer> WrapFdwPlanOptimizer(TAutoPtr<NYql::IGraphTransformer> optimizer, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
        TIntrusivePtr<TKikimrSessionContext> session, const TString& cluster, TTypeAnnotationContext& types) {
    auto request = session->Query().FdwPlan;
    struct TSlotState {
        TTableBindings Tables;
        TVector<TFdwTableSize> Sizes;
        std::optional<TFdwGenericPlanKey> Key;
        TVector<TPositionHandle> InputPositions;
    };
    auto state = std::make_shared<TSlotState>();
    auto choose = [request, state, session, cluster, &types](const TExprNode::TPtr& input, TExprContext& ctx) {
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
        const auto inputGraph = SerializeFdwGraph(*normalized, ctx, "input");
        if (inputGraph.empty() || inputGraph.size() + schemas.size() > MaxFdwGenericPlanBytes) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan skipped: unsupported or oversized optimizer input";
            return false;
        }
        TString key;
        TStringOutput out(key);
        ::SaveMany(&out, request->Key, inputGraph, schemas);
        state->Key.emplace(request->QueryContext, request->DisablePgCompatibility, std::move(key));
        if (!request->Lookup) {
            return false;
        }
        request->Candidate = request->Lookup(*state->Key, state->Sizes);
        if (!request->Candidate) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW generic plan miss: no compatible entry for this query shape and schema";
        }
        return bool(request->Candidate);
    };
    auto bind = CreateSinglePassFunctorTransformer([request, state](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = BindFdwGenericPlan(*request->Candidate, state->Tables, state->InputPositions, input->Pos(), ctx);
        request->Reused = true;
        return output ? IGraphTransformer::TStatus::Ok : IGraphTransformer::TStatus::Error;
    });
    auto capture = CreateSinglePassFunctorTransformer([request, state](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        if (state->Key) {
            auto normalized = NormalizeTables(input, state->Tables, ctx);
            if (normalized) {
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
                    auto graph = SerializeFdwGraph(*normalized, ctx, "capture");
                    if (graph.size() + positions.size() * sizeof(ui32) <= MaxFdwGenericPlanBytes) {
                        request->Captured = std::make_shared<TFdwGenericPlan>(TFdwGenericPlan{
                            *state->Key, std::move(graph), state->Sizes, std::move(positions)});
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
