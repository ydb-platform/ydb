#pragma once

#include "../html_log/cpp/optimizer_trace.h"
#include "../kqp_rbo.h"
#include "kqp_rbo_trace_format.h"

#include <memory>
#include <string>
#include <vector>
#include <util/generic/hash.h>

namespace NKikimr {
namespace NKqp {

// Keep generated graph widgets within the wire schema limits.
inline bool CanDisplayTraceGraph(size_t nodes, size_t edges) {
    return nodes <= 150 && edges <= 300;
}

struct TTraceBuildState {
    struct TName {
        size_t Slot;
        TString Token;
    };

    const TName& BindName(TInfoUnitId id, bool quotedAtom = false);
    void Define(TInfoUnitId id, const std::string& node, std::string type = {});
    void FinishSymbols();

    TTraceBuildState(THashMap<TIntrusivePtr<IOperator>, ui64>& ids, const TInfoUnitRegistry& registry,
                     const TRBOTraceLog* log = nullptr)
        : Registry(registry)
        , OperatorIds(ids)
        , Log(log)
    {}

    const TInfoUnitRegistry& Registry;
    std::shared_ptr<optimizer_trace::TextBindings> Bindings = std::make_shared<optimizer_trace::TextBindings>();
    THashMap<TIntrusivePtr<IOperator>, ui64>& OperatorIds;
    const TRBOTraceLog* Log;
    THashMap<ui32, std::vector<optimizer_trace::Target>> StageTargets;
    THashMap<ui32, std::vector<std::string>> StageSources;
    struct TExchange {
        std::string Text;
        std::vector<optimizer_trace::Target> Targets;
    };
    THashMap<TStageEdgeId, TExchange> Exchanges;
    THashMap<const IOperator*, std::vector<optimizer_trace::Target>> OperatorTargets;

private:
    struct TBinding {
        TName Name;
        std::string Definition;
        std::string Type;
        bool Ambiguous = false;
    };
    THashMap<TInfoUnitId, TBinding> Names;
    THashMap<TInfoUnitId, TName> QuotedNames;
};

optimizer_trace::Node BuildPlanNodeFromRoot(
    TOpRoot& root,
    TExprContext& ctx,
    ui32 opts,
    TTraceBuildState& state,
    bool enableCompilerOptimizations = false);
void AddPlanWidgets(optimizer_trace::Tile& tile, const TOpRoot& root, const TTraceBuildState& state);
optimizer_trace::TraceMetadata MakeHtmlTraceMetadata(std::string title);
optimizer_trace::InfoTab& TraceTab(optimizer_trace::Tile& tile, const std::string& title);

} // namespace NKqp
} // namespace NKikimr
