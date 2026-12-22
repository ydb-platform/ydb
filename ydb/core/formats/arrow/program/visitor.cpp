#include "short_circuit_logic.h"
#include "visitor.h"

#include <ydb/library/conclusion/verify/verify.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SSA_GRAPH_EXECUTION

namespace NKikimr::NArrow::NSSA::NGraph::NExecution {

TConclusion<TCompiledGraph::IVisitor::EVisitStatus> TExecutionVisitor::DoOnExit(const TCompiledGraph::TNode& node) {
    if (!SkipActivity.size()) {
        if (ExecutionNode) {
            YDB_LOG_VERIFY_OR_FAIL(Executed && ExecutionNode->GetIdentifier() == node.GetIdentifier(),
                {"event", "graph_visitor_exit_of_not_executed_node"},
                {"id", node.GetIdentifier()},
                {"execution_id", ExecutionNode->GetIdentifier()},
                {"executed", Executed});
            ExecutionNode = nullptr;
            for (auto&& i : node.GetRemoveResourceIds()) {
                Context.MutableResources().Remove(i, true);
            }
            return EVisitStatus::Finished;
        } else {
            Executed = false;
            ExecutionNode = &node;
            return EVisitStatus::NeedExecute;
        }
    } else {
        YDB_LOG_VERIFY_OR_FAIL(!ExecutionNode,
            {"event", "graph_visitor_skip_during_execution"},
            {"id", node.GetIdentifier()},
            {"execution_id", ExecutionNode->GetIdentifier()});
        SkipActivity.erase(node.GetIdentifier());
        return EVisitStatus::Skipped;
    }
}

TConclusionStatus TExecutionVisitor::DoOnComeback(const TCompiledGraph::TNode& node, const std::vector<TColumnChainInfo>& readyInputs) {
    YDB_LOG_VERIFY_OR_FAIL(!ExecutionNode,
        {"event", "graph_visitor_comeback_during_execution"},
        {"id", node.GetIdentifier()},
        {"ready", JoinSeq(",", TColumnChainInfo::ExtractColumnIds(readyInputs))});
    if (SkipActivity.empty() && node.GetProcessor()->GetProcessorType() == EProcessorType::ShortCircuitLogic) {
        const TShortCircuitLogicProcessor* logicProcessor = static_cast<const TShortCircuitLogicProcessor*>(node.GetProcessor().get());
        for (auto&& i : readyInputs) {
            auto conclusion = logicProcessor->OnInputReady(i.GetColumnId(), Context, node);
            if (conclusion.IsFail()) {
                return conclusion;
            }
            if (*conclusion) {
                SkipActivity.emplace(node.GetIdentifier());
                break;
            }
        }
    }
    return TConclusionStatus::Success();
}

}   // namespace NKikimr::NArrow::NSSA::NGraph::NExecution
