#pragma once

#include "bitset.h"

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>

#include <exception>
#include <optional>
#include <string>

namespace NKikimr::NKqp {

template <typename TNodeSet>
class TJoinHypergraph;

// A value snapshot of the last search. No solver nodes, bitset sizes,
// statistics or expression owners escape into diagnostic consumers.
struct TJoinSearchTrace {
    enum class EOutcome {
        NotStarted,
        TooManyRelations,
        OverBudget,
        Fallback,
        Completed
    };

    struct TEdge {
        TVector<size_t> Left, Right;
        EJoinKind JoinKind;
        bool LeftAny, RightAny, IsCommutative;
        TVector<TJoinColumn> LeftJoinKeys, RightJoinKeys;
    };

    bool (*AcceptGraph)(size_t nodes, size_t edges) = nullptr;
    TVector<TString> Relations;
    TVector<TEdge> Edges;
    TString GraphText;
    bool GraphFailed = false;
    std::string Algorithm;
    std::optional<ui64> PredictedTimeNs;
    EOutcome Outcome = EOutcome::NotStarted;

    void Reset() {
        *this = {.AcceptGraph = AcceptGraph};
    }

    // Snapshot the graph after applying hints exactly once. Every edge
    // has a reverse copy for traversal, even for non-commutative joins.
    template <typename TNodeSet>
    void Capture(const TJoinHypergraph<TNodeSet>& graph, const char* algorithm, ui64 predictedTimeNs) noexcept try {
        Algorithm = algorithm;
        PredictedTimeNs = predictedTimeNs;
        const auto count = graph.GetEdges().size() / 2;
        if (AcceptGraph && !AcceptGraph(graph.GetNodes().size(), count)) {
            GraphText = graph.String();
            return;
        }

        Relations.reserve(graph.GetNodes().size());
        for (const auto& node : graph.GetNodes()) {
            auto& name = Relations.emplace_back();
            if (node.RelationOptimizerNode) {
                const auto labels = node.RelationOptimizerNode->Labels();
                if (!labels.empty()) name = labels.front();
            }
        }
        auto members = [](const TNodeSet& set) {
            TVector<size_t> ids;
            for (TSetBitsIt it(set); it.HasNext();) {
                ids.push_back(it.Next());
            }
            return ids;
        };
        Edges.reserve(count);
        for (const auto& edge : graph.GetEdges()) {
            if (edge.IsReversed) continue;
            Edges.push_back({members(edge.Left), members(edge.Right), edge.JoinKind, edge.LeftAny,
                             edge.RightAny, edge.IsCommutative, edge.LeftJoinKeys, edge.RightJoinKeys});
        }
    } catch (const std::exception&) {
        // A diagnostic callback or label formatter must never select the
        // fallback plan. Drop the partial graph and leave the search alone.
        Reset();
        GraphFailed = true;
    }
};

} // namespace NKikimr::NKqp
