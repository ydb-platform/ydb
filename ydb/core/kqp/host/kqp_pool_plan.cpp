#include "kqp_pool_plan.h"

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
using TTables = TVector<TIntrusivePtr<TKikimrTableMetadata>>;
constexpr size_t MaxTemplateBytes = 256 * 1024;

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
// A matching name only admits a read to template lookup. DescribeSlots checks the actual table metadata.
bool IsPoolPath(TStringBuf path) {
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

// Read!(world, DataSource, Key(['table', String(path)]), columns, settings).
// Return the Key, rather than its string atom: literals elsewhere in the program retain their value.
const TExprNode* TableReadKey(const TExprNode& read) {
    if (read.ChildrenSize() != 5 || read.Child(1)->ChildrenSize() != 2 || !TKiDataSource::Match(read.Child(1)) ||
        !read.Child(4)->IsList() || read.Child(4)->ChildrenSize() != 0) {
        return nullptr;
    }
    const auto* key = read.Child(2);
    if (!key->IsCallable("Key") || key->ChildrenSize() != 1) {
        return nullptr;
    }
    const auto& item = key->Head();
    if (!item.IsList() || item.ChildrenSize() != 2 || !item.Head().IsAtom("table") ||
        !item.Tail().IsCallable("String") || item.Tail().ChildrenSize() != 1 || !item.Tail().Head().IsAtom()) {
        return nullptr;
    }
    return key;
}

bool DescribeSlots(const TPoolPlanRequest& request, TKikimrSessionContext& session, const TString& cluster,
        TTables& tables, TString& signature, TVector<TFdwTableSize>& sizes, TTypeAnnotationContext& types) {
    const auto& loaded = session.Tables().GetTables();
    // Levels 0-2 reuse plans independently of table size. At level 3 and above large changes
    // can change the best join strategy. Compare estimates within a factor of two at lookup.
    const bool compareStatistics = session.Config().CostBasedOptimizationLevel.Get()
        .GetOrElse(session.Config().GetDefaultCostBasedOptimizationLevel()) >= 3;
    TStringOutput out(signature);
    if (loaded.size() != request.Paths.size()) {
        return false;
    }
    for (auto& path : request.Paths) {
        auto it = FindIf(loaded, [&](const auto& entry) {
            return entry.first.first == cluster && CanonizePath(entry.first.second) == path;
        });
        if (it == loaded.end() || !it->second.Metadata) {
            return false;
        }
        const auto& meta = *it->second.Metadata;
        if (CanonizePath(meta.Name) != path || !meta.DoesExist || meta.Kind != EKikimrTableKind::Datashard
            || meta.TableType != ETableType::Table || meta.StoreType != EStoreType::Row || meta.IsIndexImplTable || meta.Temporary
            || !meta.Indexes.empty() || !meta.SysView.empty() || !meta.Attributes.empty()) {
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
        if (!IsPoolPath(path)) {
            ::SaveMany(&out, path, meta.PathId.ToString(), meta.SchemaVersion);
        }
        ::SaveMany(&out, meta.KeyColumnNames, meta.ColumnOrder, meta.TableSettings.PartitionBy, meta.PartitionedByColumns,
            session.Tables().IsTableImmutable(cluster, it->first.second));
        if (compareStatistics) {
            sizes.push_back({meta.RecordsCount, meta.DataSize});
            ::SaveMany(&out, meta.ShardsCount, meta.StatsLoaded);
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
                ::SaveMany(&out, estimate->Type, estimate->NumUniqueVals, estimate->HyperLogLog);
            }
            NKikimrKqp::TKqpColumnMetadataProto proto;
            column.ToMessage(&proto);
            ::SaveMany(&out, name, column.TypeMod, TString(proto.SerializeAsString()));
        }
        tables.push_back(it->second.Metadata);
    }
    return true;
}

// Only FDW tables get slots. Keep every other KqpTable bound to its original path, ID and version.
TExprNode::TPtr NormalizeTables(TExprNode::TPtr graph, const TTables& tables, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replace;
    THashSet<size_t> seen;
    bool valid = true;
    VisitExpr(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("KqpTable")) {
            TKqpTable table(node);
            for (size_t slot = 0; slot < tables.size(); ++slot) {
                const auto& meta = *tables[slot];
                if (table.Path().Value() == meta.Name && table.PathId().Value() == meta.PathId.ToString()
                    && table.SysView().Value().empty() && table.Version().Value() == ToString(meta.SchemaVersion)) {
                    if (IsPoolPath(meta.Name)) {
                        replace[node.Get()] = ctx.NewCallable(node->Pos(), "PgPoolReadSlot", {ctx.NewAtom(node->Pos(), ToString(slot))});
                    }
                    seen.insert(slot);
                    return false;
                }
            }
            valid = false;
            return false;
        }
        if (node->IsAtom()) {
            for (const auto& meta : tables) {
                if (IsPoolPath(meta->Name) && (node->Content().Contains(meta->Name) || node->Content() == meta->PathId.ToString())) {
                    valid = false;
                }
            }
        }
        return valid;
    });
    if (!valid || seen.size() != tables.size()) {
        return {};
    }
    return ctx.ReplaceNodes(std::move(graph), replace);
}

TExprNode::TPtr BindTemplate(const TPoolPlanTemplate& plan, const TTables& tables, const TVector<TPositionHandle>& inputPositions,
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
        if (node->IsCallable("PgPoolReadSlot")) {
            const size_t slot = FromString<size_t>(node->Head().Content());
            replace[node.Get()] = NOpt::BuildTableMeta(*tables.at(slot), node->Pos(), ctx).Ptr();
            return false;
        }
        return true;
    });
    return ctx.ReplaceNodes(std::move(graph), replace);
}

} // namespace

std::shared_ptr<TPoolPlanRequest> PrepareFdwPlanRequest(const TExprNode::TPtr& root, TExprContext& ctx,
        const TGetFdwPlanRequest& getRequest) {
    TVector<TString> paths;
    TNodeOnNodeOwnedMap keys;
    THashMap<TString, size_t> tableIndexes;
    size_t results = 0;
    bool eligible = true;
    VisitExpr(root, [&](const TExprNode::TPtr&) { return eligible; }, [&](const TExprNode::TPtr& node) {
        if (!eligible) {
            return false;
        }
        if (node->IsCallable("Read!")) {
            const auto* key = TableReadKey(*node);
            if (!key) {
                eligible = false;
                return false;
            }
            auto path = CanonizePath(TString(key->Head().Tail().Head().Content()));
            const auto [it, inserted] = tableIndexes.emplace(path, paths.size());
            if (inserted) {
                paths.push_back(path);
            }
            if (IsPoolPath(path)) {
                keys[key] = ctx.NewCallable(key->Pos(), "PgPoolReadSlot",
                    {ctx.NewAtom(key->Pos(), ExtractParent(path)), ctx.NewAtom(key->Pos(), ToString(it->second))});
            }
        } else if (node->IsCallable("Write!")) {
            eligible = ++results == 1 && node->ChildrenSize() > 1 && node->Child(1)->IsCallable("DataSink")
                && node->Child(1)->ChildrenSize() == 1 && node->Child(1)->Head().IsAtom("result");
        } else if (node->IsCallable({"EvaluateExpr", "EvaluateAtom", "EvaluateType"})) {
            eligible = false;
        }
        return eligible;
    });
    if (!eligible || keys.empty() || results != 1) {
        YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan template skipped: expected static table reads and one read-only result";
        return {};
    }
    // The full translated program keeps predicates, literals, parameters and Configure! settings in the key.
    auto normalized = ctx.ReplaceNodes(TExprNode::TPtr(root), keys);
    auto key = SerializeFdwGraph(*normalized, ctx, "program");
    if (key.size() > 65536) {
        YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan template skipped: YQL key exceeds 64 KiB";
        return {};
    }
    auto request = getRequest();
    request->SourcePositions.clear();
    request->SourcePositions.push_back(TPositionHandle{});
    VisitExpr(normalized, [&](const TExprNode::TPtr& node) {
        request->SourcePositions.push_back(node->Pos());
        return true;
    });
    request->Key = std::move(key);
    request->Paths = std::move(paths);
    return request;
}

TAutoPtr<NYql::IGraphTransformer> WrapPoolPlanOptimizer(TAutoPtr<NYql::IGraphTransformer> optimizer, TAutoPtr<NYql::IGraphTransformer> annotateBoundPlan,
        TIntrusivePtr<TKikimrSessionContext> session, const TString& cluster, TTypeAnnotationContext& types) {
    auto request = session->Query().PoolPlan;
    struct TSlotState {
        TTables Tables;
        TVector<TFdwTableSize> Sizes;
        TString Key;
        TVector<TPositionHandle> InputPositions;
    };
    auto state = std::make_shared<TSlotState>();
    auto choose = [request, state, session, cluster, &types](const TExprNode::TPtr& input, TExprContext& ctx) {
        state->Tables.clear();
        state->Sizes.clear();
        TString schemas;
        state->Key.clear();
        state->InputPositions.clear();
        if (!DescribeSlots(*request, *session, cluster, state->Tables, schemas, state->Sizes, types)) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan template skipped: unsupported table metadata";
            return false;
        }
        // Earlier passes may have folded input expressions. Reuse only the same optimizer input.
        auto normalized = NormalizeTables(input, state->Tables, ctx);
        if (!normalized) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan template skipped: optimizer input has an unrecognized table reference";
            return false;
        }
        // Equal serialized DAGs have the same preorder. Keep source locations from this request.
        state->InputPositions = request->SourcePositions;
        VisitExpr(normalized, [&](const TExprNode::TPtr& node) {
            state->InputPositions.push_back(node->Pos());
            return true;
        });
        const auto inputGraph = SerializeFdwGraph(*normalized, ctx, "input");
        if (inputGraph.empty() || inputGraph.size() + schemas.size() > MaxTemplateBytes) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan template skipped: unsupported or oversized optimizer input";
            return false;
        }
        TStringOutput out(state->Key);
        ::SaveMany(&out, request->Key, inputGraph, schemas);
        if (!request->Lookup) {
            return false;
        }
        request->Candidate = request->Lookup(state->Key, state->Sizes);
        if (!request->Candidate) {
            YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan template miss: no compatible entry for this query shape and schema";
        }
        return bool(request->Candidate);
    };
    auto bind = CreateSinglePassFunctorTransformer([request, state](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = BindTemplate(*request->Candidate, state->Tables, state->InputPositions, input->Pos(), ctx);
        request->Reused = true;
        return output ? IGraphTransformer::TStatus::Ok : IGraphTransformer::TStatus::Error;
    });
    auto capture = CreateSinglePassFunctorTransformer([request, state](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        output = input;
        if (!state->Key.empty()) {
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
                    if (graph.size() + positions.size() * sizeof(ui32) <= MaxTemplateBytes) {
                        request->Captured = std::make_shared<TPoolPlanTemplate>(TPoolPlanTemplate{
                            state->Key, std::move(graph), state->Sizes, std::move(positions)});
                    }
                } else {
                    YQL_CLOG(DEBUG, ProviderKqp) << "FDW plan template skipped: unmapped optimizer source position";
                }
            }
        }
        return IGraphTransformer::TStatus::Ok;
    });
    auto cold = CreateCompositeGraphTransformer({
        TTransformStage(optimizer, "Optimize", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(capture.Release(), "CapturePoolPlan", TIssuesIds::DEFAULT_ERROR)
    }, false);
    return CreateChoiceGraphTransformer(choose,
        TTransformStage(CreateCompositeGraphTransformer({
            TTransformStage(bind.Release(), "BindFdwPlan", TIssuesIds::DEFAULT_ERROR),
            TTransformStage(annotateBoundPlan.Release(), "AnnotateBoundFdwPlan", TIssuesIds::DEFAULT_ERROR)
        }, false), "ReuseFdwPlan", TIssuesIds::DEFAULT_ERROR),
        TTransformStage(cold, "OptimizeAndCapture", TIssuesIds::DEFAULT_ERROR));
}

} // namespace NKikimr::NKqp
