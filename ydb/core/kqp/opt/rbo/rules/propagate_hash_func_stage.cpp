#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

namespace NKikimr::NKqp {

namespace {

bool PreservesPartitioning(const TConnection& connection) {
    return IsConnection<TMapConnection>(connection) || IsConnection<TStreamLookupConnection>(connection);
}

// Stage assignment has already decided which inputs to shuffle. Choose the hash
// for each remaining shuffle so equal join keys reach the same task.
//
// Map and StreamLookup preserve partitioning, so follow them in both directions
// from each ColumnShard scan. Shuffles into any stage we reach must use the
// ColumnShard hash. A shuffle starts a new distribution, so we stop there.
//
// For example, assume the default is HashV2 and ColumnShard uses ColumnShardHashV1.
//   A --Shuffle--> J1 <--Shuffle-- B
//     Both shuffles use HashV2 if no downstream stage constrains J1.
//   CS scan --Map--> J <--Shuffle-- B
//     B must use ColumnShardHashV1 to match the scan.
//   J1 --Map--> J2 <--Map-- CS scan
//     The scan's hash propagates back through J2 to J1. Both shuffles feeding
//     J1 must use ColumnShardHashV1 even though J2 has no shuffles of its own.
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
