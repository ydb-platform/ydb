#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

namespace NKikimr::NKqp {

namespace {

bool PreservesPartitioning(const TConnection& connection) {
    return IsConnection<TMapConnection>(connection) || IsConnection<TStreamLookupConnection>(connection);
}

// Both ends of a partition-preserving connection must use the same hash.
// A shuffle starts a new distribution and stops the constraint.
THashSet<TStageId> ColumnShardHashStages(const TStageGraph& graph) {
    THashSet<TStageId> visited;
    TVector<const TStage*> pending;
    const auto visit = [&](const TStage& stage) {
        if (visited.insert(stage.Id()).second) {
            pending.push_back(&stage);
        }
    };
    for (const auto* stage : graph.Stages()) {
        if (stage->StorageType() == NYql::EStorageType::ColumnStorage) {
            visit(*stage);
        }
    }
    while (!pending.empty()) {
        const auto* stage = pending.back();
        pending.pop_back();
        for (const auto* edge : graph.IncomingEdges(*stage)) {
            if (PreservesPartitioning(edge->Connection())) {
                visit(edge->Producer());
            }
        }
        for (const auto* edge : graph.OutgoingEdges(*stage)) {
            if (PreservesPartitioning(edge->Connection())) {
                visit(edge->Consumer());
            }
        }
    }
    return visited;
}

} // anonymous namespace

TPropagateHashFuncStage::TPropagateHashFuncStage()
    : IRBOStage("Hash function propagation")
{}

void TPropagateHashFuncStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
    auto& graph = root.PlanProps.StageGraph;
    const auto& config = *ctx.KqpCtx.Config;
    const auto defaultHash = config.HashShuffleFuncType.Get().GetOrElse(config.GetDqDefaultHashShuffleFuncType());
    const auto shardHash = config.ColumnShardHashShuffleFuncType.Get().GetOrElse(NYql::NDq::EHashShuffleFuncType::ColumnShardHashV1);
    const auto constrained = ColumnShardHashStages(graph);
    for (auto* edge : graph.Edges()) {
        if (IsConnection<TShuffleConnection>(edge->Connection())) {
            edge->SetShuffleHashFunction(constrained.contains(edge->Consumer().Id()) ? shardHash : defaultHash);
        }
    }
}

} // namespace NKikimr::NKqp
