#include "stream_logic.h"
#include "visitor.h"

#include <ydb/library/conclusion/verify/verify.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SSA_GRAPH_EXECUTION

namespace NKikimr::NArrow::NSSA::NGraph::NExecution {

TConclusion<TCompiledGraph::IVisitor::EVisitStatus> TExecutionVisitor::DoOnExit(const TCompiledGraph::TNode& node) {
    if (!SkipActivity.size()) {
        if (ExecutionNode) {
<<<<<<< HEAD
            AFL_VERIFY(Executed);
            AFL_VERIFY(ExecutionNode->GetIdentifier() == node.GetIdentifier());
=======
            YDB_LOG_VERIFY_OR_FAIL(Executed && ExecutionNode->GetIdentifier() == node.GetIdentifier(),
                {"event", "graph_visitor_exit_of_not_executed_node"},
                {"id", node.GetIdentifier()},
                {"execution_id", ExecutionNode->GetIdentifier()},
                {"executed", Executed});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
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
<<<<<<< HEAD
        AFL_VERIFY(!ExecutionNode);
=======
        YDB_LOG_VERIFY_OR_FAIL(!ExecutionNode,
            {"event", "graph_visitor_skip_during_execution"},
            {"id", node.GetIdentifier()},
            {"execution_id", ExecutionNode->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        SkipActivity.erase(node.GetIdentifier());
        return EVisitStatus::Skipped;
    }
}

TConclusionStatus TExecutionVisitor::DoOnComeback(const TCompiledGraph::TNode& node, const std::vector<TColumnChainInfo>& readyInputs) {
<<<<<<< HEAD
    AFL_VERIFY(!ExecutionNode)("id", node.GetIdentifier())("ready", JoinSeq(",", TColumnChainInfo::ExtractColumnIds(readyInputs)));
    if (SkipActivity.empty() && node.GetProcessor()->GetProcessorType() == EProcessorType::StreamLogic) {
        const TStreamLogicProcessor* streamProc = static_cast<const TStreamLogicProcessor*>(node.GetProcessor().get());
=======
    YDB_LOG_VERIFY_OR_FAIL(!ExecutionNode,
        {"event", "graph_visitor_comeback_during_execution"},
        {"id", node.GetIdentifier()},
        {"ready", JoinSeq(",", TColumnChainInfo::ExtractColumnIds(readyInputs))});
    if (SkipActivity.empty() && node.GetProcessor()->GetProcessorType() == EProcessorType::ShortCircuitLogic) {
        const TShortCircuitLogicProcessor* logicProcessor = static_cast<const TShortCircuitLogicProcessor*>(node.GetProcessor().get());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        for (auto&& i : readyInputs) {
            auto conclusion = streamProc->OnInputReady(i.GetColumnId(), Context, node);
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
