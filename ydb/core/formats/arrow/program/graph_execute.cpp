#include "execution.h"
#include "graph_execute.h"
#include "graph_optimization.h"
#include "visitor.h"

<<<<<<< HEAD
=======
#include <limits>

#include <ydb/library/conclusion/verify/verify.h>

>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
#include <yql/essentials/minikql/mkql_terminator.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SSA_GRAPH_EXECUTION

namespace NKikimr::NArrow::NSSA::NGraph::NExecution {

class TResourceUsageInfo {
private:
    YDB_READONLY_DEF(std::optional<ui32>, LastUsage);
    YDB_READONLY_DEF(std::optional<ui32>, Construct);

public:
    void InUsage(const ui32 stepIdx) {
<<<<<<< HEAD
        AFL_VERIFY(!!Construct);
        if (!!LastUsage) {
            AFL_VERIFY(*LastUsage < stepIdx);
=======
        YDB_LOG_VERIFY_OR_THROW(!!Construct);
        if (!!LastUsage) {
            YDB_LOG_VERIFY_OR_THROW(*LastUsage < stepIdx);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        LastUsage = stepIdx;
    }

    void Constructed(const ui32 stepIdx) {
        if (!Construct) {
            Construct = stepIdx;
        } else {
<<<<<<< HEAD
            AFL_VERIFY(Construct < stepIdx);
=======
            YDB_LOG_VERIFY_OR_THROW(Construct < stepIdx);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    }
};

class TStepResourcesUsage {
private:
    YDB_READONLY_DEF(THashSet<ui32>, LastUsageResources);

public:
    void OnLastUsage(const ui32 resourceId) {
<<<<<<< HEAD
        AFL_VERIFY(LastUsageResources.emplace(resourceId).second);
=======
        YDB_LOG_VERIFY_OR_THROW(LastUsageResources.emplace(resourceId).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
};

TConclusion<std::shared_ptr<TCompiledGraph>> TCompiledGraph::Build(const NOptimization::TGraph& original, const IColumnResolver& resolver) {
    std::shared_ptr<TCompiledGraph> result(new TCompiledGraph());
    if (const auto status = result->Initialize(original, resolver); status.IsFail()) {
        return status;
    }
    return result;
}

TConclusionStatus TCompiledGraph::Initialize(const NOptimization::TGraph& original, const IColumnResolver& resolver) {
    for (auto&& i : original.GetNodes()) {
        Nodes.emplace(i.first, std::make_shared<TNode>(i.first, i.second->GetProcessor()));
    }
    for (auto&& n : original.GetNodes()) {
        auto itTo = Nodes.find(n.first);
<<<<<<< HEAD
        AFL_VERIFY(itTo != Nodes.end());
        for (auto&& from : n.second->GetInputEdges()) {
            auto itFrom = Nodes.find(from.first.GetNodeId());
            AFL_VERIFY(itFrom != Nodes.end());
            itFrom->second->ConnectTo(itTo->second.get());
=======
        YDB_LOG_VERIFY_OR_FAIL(itTo != Nodes.end(),
            {"event", "graph_node_not_found"},
            {"node_id", n.first});
        for (auto&& from : n.second->GetInputEdges()) {
            auto itFrom = Nodes.find(from.first.GetNodeId());
            YDB_LOG_VERIFY_OR_FAIL(itFrom != Nodes.end(),
                {"event", "graph_input_node_not_found"},
                {"node_id", n.first},
                {"input_node_id", from.first.GetNodeId()});
            YDB_LOG_VERIFY_OR_FAIL(itFrom->second->ConnectTo(itTo->second.get()),
                {"event", "graph_edge_duplicated"},
                {"from", from.first.GetNodeId()},
                {"to", n.first});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    }
    std::vector<TNode*> currentNodes;
    for (auto&& n : Nodes) {
        if (n.second->GetInputEdges().empty()) {
            currentNodes.emplace_back(n.second.get());
            n.second->CalcWeight(resolver, 0);
        }
    }
    ui32 nodesCount = currentNodes.size();
    while (currentNodes.size()) {
        std::vector<TNode*> nextNodes;
        THashMap<ui32, ui64> weightByNode;
        THashSet<ui32> nextNodeIds;
        for (auto&& i : currentNodes) {
            for (auto&& neighbor : i->GetOutputEdges()) {
                if (!nextNodeIds.emplace(neighbor->GetIdentifier()).second) {
                    continue;
                }
<<<<<<< HEAD
                AFL_VERIFY(!neighbor->HasWeight());
=======
                YDB_LOG_VERIFY_OR_FAIL(!neighbor->HasWeight(),
                    {"event", "graph_node_weight_calculated_twice"},
                    {"node_id", neighbor->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                bool hasWeight = true;
                ui64 sumWeight = 0;
                for (auto&& test : neighbor->GetInputEdges()) {
                    if (!test->HasWeight()) {
                        hasWeight = false;
                        break;
                    }
                    sumWeight += test->GetWeight();
                }
                if (hasWeight) {
                    weightByNode[neighbor->GetIdentifier()] = sumWeight;
                    nextNodes.emplace_back(neighbor);
                }
            }
        }
        for (auto&& i : nextNodes) {
            ++nodesCount;
            auto it = weightByNode.find(i->GetIdentifier());
<<<<<<< HEAD
            AFL_VERIFY(it != weightByNode.end());
=======
            YDB_LOG_VERIFY_OR_FAIL(it != weightByNode.end(),
                {"event", "graph_node_weight_not_found"},
                {"node_id", i->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            i->CalcWeight(resolver, it->second);
        }
        currentNodes = std::move(nextNodes);
    }
<<<<<<< HEAD
    AFL_VERIFY(nodesCount == Nodes.size())("init", nodesCount)("nodes", Nodes.size());
=======
    // Every node is reachable from the sources exactly once; a cycle or a dangling node breaks the invariant.
    YDB_LOG_VERIFY_OR_FAIL(nodesCount == Nodes.size(),
        {"event", "graph_is_not_acyclic"},
        {"init", nodesCount},
        {"nodes", Nodes.size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

    {
        std::vector<ui32> toRemoveConst;
        for (auto&& i : Nodes) {
            i.second->SortInputs();
            if (!i.second->GetOutputEdges().size()) {
<<<<<<< HEAD
                if (i.second->GetProcessor()->GetProcessorType() == EProcessorType::Filter ||
                    i.second->GetProcessor()->GetProcessorType() == EProcessorType::DistinctMarker) {
                    AFL_VERIFY(!IsFilterRoot(i.second->GetIdentifier()));
                    FilterRoot.emplace_back(i.second);
                } else if (i.second->GetProcessor()->GetProcessorType() == EProcessorType::Projection) {
                    AFL_VERIFY(!ResultRoot)("debug", DebugDOT());
=======
                if (i.second->GetProcessor()->GetProcessorType() == EProcessorType::Filter) {
                    YDB_LOG_VERIFY_OR_FAIL(!IsFilterRoot(i.second->GetIdentifier()),
                        {"event", "graph_filter_root_duplicated"},
                        {"node_id", i.second->GetIdentifier()});
                    FilterRoot.emplace_back(i.second);
                } else if (i.second->GetProcessor()->GetProcessorType() == EProcessorType::Projection) {
                    YDB_LOG_VERIFY_OR_FAIL(!ResultRoot,
                        {"event", "graph_result_root_duplicated"},
                        {"node_id", i.second->GetIdentifier()},
                        {"debug", DebugDOT()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                    ResultRoot = i.second;
                } else {
                    toRemoveConst.emplace_back(i.first);
                }
            }
        }
        for (auto&& i : toRemoveConst) {
            Nodes.erase(i);
        }
    }
    THashMap<ui32, TResourceUsageInfo> usage;
    std::vector<TNode*> sortedNodes;
    {
        ui32 currentIndex = 0;
        auto itConclusion = BuildIterator(nullptr);
        if (itConclusion.IsFail()) {
            return itConclusion;
        }
        auto it = itConclusion.DetachResult();
        while (it->IsValid()) {
            it->MutableCurrentNode().SetSequentialIdx(currentIndex);
            for (auto&& i : it->GetProcessorVerified()->GetInput()) {
                if (!i.GetColumnId()) {
                    continue;
                }
                if (resolver.HasColumn(i.GetColumnId())) {
                    if (IsFilterRoot(it->GetCurrentGraphNode()->GetIdentifier())) {
                        FilterColumns.emplace(i.GetColumnId());
                    }
                    SourceColumns.emplace(i.GetColumnId());
                }
                usage[i.GetColumnId()].InUsage(currentIndex);
            }
            for (auto&& i : it->GetProcessorVerified()->GetOutput()) {
                if (!i.GetColumnId()) {
                    continue;
                }
                usage[i.GetColumnId()].Constructed(currentIndex);
            }
            sortedNodes.emplace_back(&it->MutableCurrentNode());
            ++currentIndex;
            if (const auto status = it->Next(); status.IsFail()) {
                return status;
            }
        }
    }
<<<<<<< HEAD
    AFL_VERIFY(sortedNodes.size() == Nodes.size())("debug", DebugDOT());
=======
    YDB_LOG_VERIFY_OR_FAIL(sortedNodes.size() == Nodes.size(),
        {"event", "graph_nodes_unreachable_from_roots"},
        {"sorted", sortedNodes.size()},
        {"nodes", Nodes.size()},
        {"debug", DebugDOT()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    THashMap<ui32, TStepResourcesUsage> stepInfo;
    for (auto&& u : usage) {
        if (u.second.GetLastUsage()) {
            stepInfo[*u.second.GetLastUsage()].OnLastUsage(u.first);
        }
    }
    for (auto&& i : stepInfo) {
<<<<<<< HEAD
        AFL_VERIFY(i.first < sortedNodes.size());
=======
        YDB_LOG_VERIFY_OR_FAIL(i.first < sortedNodes.size(),
            {"event", "graph_step_index_out_of_range"},
            {"step", i.first},
            {"nodes", sortedNodes.size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto* node = sortedNodes[i.first];
        if (i.first + 1 != sortedNodes.size()) {
            node->SetRemoveResourceIds(i.second.GetLastUsageResources());
        }
    }
    YDB_LOG_TRACE("",
        {"graphConstructed", DebugDOT()});
    return TConclusionStatus::Success();
}

TConclusion<std::unique_ptr<TAccessorsCollection>> TCompiledGraph::Apply(
    IDataSource& source, std::unique_ptr<TAccessorsCollection>&& resources) const {
    TProcessorContext context(source, std::move(resources), std::nullopt, false);
    NMiniKQL::TThrowingBindTerminator bind;
    std::shared_ptr<TExecutionVisitor> visitor = std::make_shared<TExecutionVisitor>(std::move(context));
    auto itConclusion = BuildIterator(visitor);
    if (itConclusion.IsFail()) {
        return itConclusion;
    }
    for (auto it = itConclusion.DetachResult(); it->IsValid();) {
        {
            auto conclusion = visitor->Execute();
            if (conclusion.IsFail()) {
                return conclusion;
<<<<<<< HEAD
            } else {
                AFL_VERIFY(!conclusion->IsPending());
=======
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
            // The in-place application has no data source to wait for.
            YDB_LOG_VERIFY_OR_FAIL(!conclusion->IsPending(),
                {"event", "graph_apply_pending_result"},
                {"node_id", it->GetCurrentNodeId()});
        }
        if (visitor->MutableContext().GetResources().HasDataAndResultIsEmpty()) {
            visitor->MutableContext().MutableResources().Clear();
            return visitor->MutableContext().ExtractResources();
        }
        {
            auto conclusion = it->Next();
            if (conclusion.IsFail()) {
                return conclusion;
            }
        }
    }
    return visitor->MutableContext().ExtractResources();
}

NJson::TJsonValue TCompiledGraph::DebugJson() const {
    NJson::TJsonValue result = NJson::JSON_MAP;
    auto& jsonNodes = result.InsertValue("nodes", NJson::JSON_MAP);
    for (auto&& i : Nodes) {
        jsonNodes.InsertValue(::ToString(i.first), i.second->DebugJson());
    }
    auto& jsonEdges = result.InsertValue("edges", NJson::JSON_ARRAY);
    for (auto&& i : Nodes) {
        auto& jsonProcessor = jsonEdges.AppendValue(NJson::JSON_MAP);
        jsonProcessor.InsertValue("owner_id", i.first);
        auto& jsonInputs = jsonProcessor.InsertValue("inputs", NJson::JSON_ARRAY);
        for (auto&& input : i.second->GetInputEdges()) {
            auto& jsonEdge = jsonInputs.AppendValue(NJson::JSON_MAP);
            jsonEdge.InsertValue("from", input->GetIdentifier());
        }
    }
    return result;
}

TString TCompiledGraph::DebugDOT(const THashSet<ui32>& special) const {
    TStringBuilder result;
    result << "digraph program {";
    std::map<ui32, ui32> remapSeqToId;
    for (auto&& i : Nodes) {
        if (i.second->GetSequentialIdx(-1) != -1) {
            remapSeqToId.emplace(i.second->GetSequentialIdx(), i.first);
        }
        NJson::TJsonValue quote;
        quote.AppendValue(i.second->GetProcessor()->DebugJson().GetStringRobust());
        const TString data = quote.GetStringRobust();
        TStringBuilder label;
        label << "N" << i.second->GetSequentialIdx(-1) << "(" << i.second->GetWeight() << ")" << ":" << data.substr(2, data.size() - 4) << "\\n";
        if (i.second->GetRemoveResourceIds().size()) {
            label << "REMOVE:" << JoinSeq(",", i.second->GetRemoveResourceIds());
        }
        result << "N" << i.second->GetIdentifier() << "[shape=box, label=\"" << label << "\"";
        if (special.size()) {
            if (special.contains(i.second->GetIdentifier())) {
                result << ",style=filled,color=\"#99FF99\"";
            } else {
                result << ",style=filled,color=\"#777777\"";
            }
        } else {
            if (i.second->GetOutputEdges().empty()) {
                result << ",style=filled,color=\"#FFAAAA\"";
            } else if (i.second->GetProcessor()->GetProcessorType() == EProcessorType::AssembleOriginalData ||
                       i.second->GetProcessor()->GetProcessorType() == EProcessorType::FetchOriginalData) {
                result << ",style=filled,color=\"#FFFF88\"";
            }
        }
        result << "];" << Endl;
        ui32 idx = 1;
        for (auto&& input : i.second->GetInputEdges()) {
            result << "N" << input->GetIdentifier() << " -> " << "N" << i.second->GetIdentifier() << "[label=\"" + ::ToString(idx) + "\"];"
                   << Endl;
            ++idx;
        }
    }
    if (remapSeqToId.size()) {
        TStringBuilder seq;
        for (auto&& i : remapSeqToId) {
            if (seq.size()) {
                seq << "->";
            }
            seq << "N" << i.second;
        }
        seq << "[color=red];";
        result << seq << Endl;
    }
    result << "}";
    return result;
}

TConclusion<std::shared_ptr<TCompiledGraph::TIterator>> TCompiledGraph::BuildIterator(const std::shared_ptr<IVisitor>& visitor) const {
    auto result = std::make_shared<TIterator>(visitor);
    auto rootNodes = FilterRoot;
    rootNodes.emplace_back(ResultRoot);
    if (const auto status = result->Reset(std::move(rootNodes)); status.IsFail()) {
        return status;
    }
    return result;
}

bool TCompiledGraph::IsFilterRoot(const ui32 identifier) const {
    for (auto&& i : FilterRoot) {
        if (i->GetIdentifier() == identifier) {
            return true;
        }
    }
    return false;
}

TString TCompiledGraph::DebugStats() const {
    std::map<EProcessorType, ui32> countProcType;
    std::map<EProcessorType, ui32> countProcTypeWithSub;
    for (auto&& [_, i] : Nodes) {
        ++countProcType[i->GetProcessor()->GetProcessorType()];
        if (i->GetProcessor()->HasSubColumns()) {
            ++countProcTypeWithSub[i->GetProcessor()->GetProcessorType()];
        }
    }
    TStringBuilder result;
    result << "[TOTAL:";
    for (auto&& i : countProcType) {
        result << i.first << ":" << i.second << ";";
    }
    result << "];";
    result << "SUB:[";
    for (auto&& i : countProcTypeWithSub) {
        result << i.first << ":" << i.second << ";";
    }
    result << "];";
    return result;
}

TConclusionStatus TCompiledGraph::TIterator::ProvideCurrentToExecute() {
    while (true) {
<<<<<<< HEAD
        AFL_VERIFY(CurrentNode);
=======
        YDB_LOG_VERIFY_OR_FAIL(CurrentNode,
            {"event", "graph_iterator_no_current_node"});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        if (Visitor) {
            auto conclusion = Visitor->OnEnter(*CurrentNode);
            if (conclusion.IsFail()) {
                return conclusion;
            }
        }
        NodesStack.emplace_back(CurrentNode);
        auto it = Statuses.find(CurrentNode->GetIdentifier());
        if (it == Statuses.end()) {
<<<<<<< HEAD
            AFL_VERIFY(Statuses.emplace(CurrentNode->GetIdentifier(), ENodeStatus::InProgress).second);
=======
            Statuses.emplace(CurrentNode->GetIdentifier(), ENodeStatus::InProgress);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            bool needInput = false;
            for (auto&& input : CurrentNode->GetInputEdges()) {
                auto it = Statuses.find(input->GetIdentifier());
                if (it == Statuses.end()) {
                    CurrentNode = input;
                    needInput = true;
                    break;
                } else {
<<<<<<< HEAD
                    AFL_VERIFY(it->second == ENodeStatus::Finished);
=======
                    // An input still in progress means the node depends on itself.
                    YDB_LOG_VERIFY_OR_FAIL(it->second == ENodeStatus::Finished,
                        {"event", "graph_iterator_input_in_progress"},
                        {"node_id", CurrentNode->GetIdentifier()},
                        {"input_id", input->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                }
            }
            if (!needInput) {
                break;
            }
        } else {
<<<<<<< HEAD
            AFL_VERIFY(it->second == ENodeStatus::Finished);
=======
            YDB_LOG_VERIFY_OR_FAIL(it->second == ENodeStatus::Finished,
                {"event", "graph_iterator_node_in_progress"},
                {"node_id", CurrentNode->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            NodesStack.pop_back();
            if (NodesStack.size()) {
                CurrentNode = NodesStack.back();
            } else {
                CurrentNode = nullptr;
            }
            break;
        }
    }
    return TConclusionStatus::Success();
}

TConclusion<bool> TCompiledGraph::TIterator::GlobalInitialize() {
    while (!IsValid()) {
        if (CurrentGraphNodeIdx + 1 < GraphNodes.size()) {
            ++CurrentGraphNodeIdx;
        } else {
            break;
        }
        CurrentGraphNode = GraphNodes[CurrentGraphNodeIdx];
        CurrentNode = CurrentGraphNode.get();
        auto conclusion = ProvideCurrentToExecute();
        if (conclusion.IsFail()) {
            return conclusion;
        }
    }
    return IsValid();
}

TConclusion<bool> TCompiledGraph::TIterator::Reset(std::vector<std::shared_ptr<TCompiledGraph::TNode>>&& graphNodes) {
    GraphNodes = std::move(graphNodes);
    GraphNodes.erase(std::remove_if(GraphNodes.begin(), GraphNodes.end(),
                         [](const std::shared_ptr<TCompiledGraph::TNode>& item) {
                             return !item;
                         }),
        GraphNodes.end());
    if (GraphNodes.size()) {
        CurrentGraphNode = GraphNodes.front();
        CurrentGraphNodeIdx = 0;
        CurrentNode = CurrentGraphNode.get();
        {
            auto conclusion = ProvideCurrentToExecute();
            if (conclusion.IsFail()) {
                return conclusion;
            }
        }
        return GlobalInitialize();
    } else {
        return false;
    }
}

TConclusion<bool> TCompiledGraph::TIterator::Next() {
<<<<<<< HEAD
    AFL_VERIFY(CurrentNode);
    AFL_VERIFY(NodesStack.size());
    bool skipFlag = false;
    if (Visitor) {
        AFL_VERIFY(NodesStack.back());
=======
    YDB_LOG_VERIFY_OR_FAIL(CurrentNode && NodesStack.size() && NodesStack.back(),
        {"event", "graph_iterator_next_on_invalid"},
        {"has_current", !!CurrentNode},
        {"stack", NodesStack.size()});
    bool skipFlag = false;
    if (Visitor) {
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto conclusion = Visitor->OnExit(*NodesStack.back());
        if (conclusion.IsFail()) {
            return conclusion;
        }
        if (*conclusion == IVisitor::EVisitStatus::NeedExecute) {
            return true;
        }
        if (*conclusion == IVisitor::EVisitStatus::Skipped) {
            skipFlag = true;
        }
    }
    TNode* nextNode = nullptr;
    if (NodesStack.size() > 1) {
        auto owner = NodesStack[NodesStack.size() - 2];
<<<<<<< HEAD
        AFL_VERIFY(owner);
=======
        YDB_LOG_VERIFY_OR_FAIL(owner,
            {"event", "graph_iterator_owner_missed"},
            {"node_id", CurrentNode->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        bool found = false;
        for (ui32 idx = 0; idx < owner->GetInputEdges().size(); ++idx) {
            if (found) {
                auto itStatus = Statuses.find(owner->GetInputEdges()[idx]->GetIdentifier());
                if (itStatus == Statuses.end()) {
                    nextNode = owner->GetInputEdges()[idx];
                    break;
                } else {
<<<<<<< HEAD
                    AFL_VERIFY(itStatus->second == ENodeStatus::Finished);
=======
                    YDB_LOG_VERIFY_OR_FAIL(itStatus->second == ENodeStatus::Finished,
                        {"event", "graph_iterator_sibling_in_progress"},
                        {"node_id", owner->GetInputEdges()[idx]->GetIdentifier()},
                        {"owner_id", owner->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                }
            } else if (owner->GetInputEdges()[idx]->GetIdentifier() == CurrentNode->GetIdentifier()) {
                if (Visitor) {
                    std::vector<TColumnChainInfo> columnsInput;
                    for (auto&& out : owner->GetInputEdges()[idx]->GetProcessor()->GetOutput()) {
                        if (owner->GetProcessor()->HasInput(out.GetColumnId())) {
                            columnsInput.emplace_back(out.GetColumnId());
                        }
                    }
<<<<<<< HEAD
                    AFL_VERIFY(columnsInput.size());
=======
                    YDB_LOG_VERIFY_OR_FAIL(columnsInput.size(),
                        {"event", "graph_iterator_input_without_resources"},
                        {"node_id", CurrentNode->GetIdentifier()},
                        {"owner_id", owner->GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                    auto conclusion = Visitor->OnComeback(*owner, columnsInput);
                    if (conclusion.IsFail()) {
                        return conclusion;
                    }
                }
                found = true;
            }
        }
<<<<<<< HEAD
        AFL_VERIFY(found);
    }
    AFL_VERIFY(NodesStack.size());
    NodesStack.pop_back();
    auto itStatus = Statuses.find(CurrentNode->GetIdentifier());
    AFL_VERIFY(itStatus != Statuses.end());
    AFL_VERIFY(itStatus->second == ENodeStatus::InProgress);
=======
        YDB_LOG_VERIFY_OR_FAIL(found,
            {"event", "graph_iterator_current_not_in_owner_inputs"},
            {"node_id", CurrentNode->GetIdentifier()},
            {"owner_id", owner->GetIdentifier()});
    }
    NodesStack.pop_back();
    auto itStatus = Statuses.find(CurrentNode->GetIdentifier());
    YDB_LOG_VERIFY_OR_FAIL(itStatus != Statuses.end() && itStatus->second == ENodeStatus::InProgress,
        {"event", "graph_iterator_current_not_in_progress"},
        {"node_id", CurrentNode->GetIdentifier()},
        {"found", itStatus != Statuses.end()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (skipFlag) {
        Statuses.erase(itStatus);
    } else {
        itStatus->second = ENodeStatus::Finished;
    }
    if (!!nextNode) {
        CurrentNode = nextNode;
        auto conclusion = ProvideCurrentToExecute();
        if (conclusion.IsFail()) {
            return conclusion;
        }
    } else {
        if (NodesStack.size()) {
            CurrentNode = NodesStack.back();
        } else {
            CurrentNode = nullptr;
        }
    }
    return GlobalInitialize();
}

TConclusion<TCompiledGraph::IVisitor::EVisitStatus> TCompiledGraph::IVisitor::OnExit(const TCompiledGraph::TNode& node) {
<<<<<<< HEAD
    AFL_VERIFY(node.GetProcessor());
=======
    YDB_LOG_VERIFY_OR_FAIL(node.GetProcessor(),
        {"event", "graph_node_without_processor"},
        {"id", node.GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto conclusion = DoOnExit(node);
    if (conclusion.IsFail()) {
        return conclusion;
    }
    if (*conclusion == EVisitStatus::Finished) {
<<<<<<< HEAD
        AFL_VERIFY(Current.erase(node.GetIdentifier()))("id", node.GetIdentifier());
    } else if (*conclusion == EVisitStatus::Skipped) {
        AFL_VERIFY(Current.erase(node.GetIdentifier()))("id", node.GetIdentifier());
        AFL_VERIFY(Visited.erase(node.GetIdentifier()))("id", node.GetIdentifier());
    } else {
        AFL_VERIFY(Executed.emplace(node.GetIdentifier()).second)("id", node.GetIdentifier());
=======
        YDB_LOG_VERIFY_OR_FAIL(Current.erase(node.GetIdentifier()),
            {"event", "graph_visitor_exit_not_entered"},
            {"id", node.GetIdentifier()});
    } else if (*conclusion == EVisitStatus::Skipped) {
        YDB_LOG_VERIFY_OR_FAIL(Current.erase(node.GetIdentifier()),
            {"event", "graph_visitor_skip_not_entered"},
            {"id", node.GetIdentifier()});
        YDB_LOG_VERIFY_OR_FAIL(Visited.erase(node.GetIdentifier()),
            {"event", "graph_visitor_skip_not_visited"},
            {"id", node.GetIdentifier()});
    } else {
        YDB_LOG_VERIFY_OR_FAIL(Executed.emplace(node.GetIdentifier()).second,
            {"event", "graph_visitor_executed_twice"},
            {"id", node.GetIdentifier()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
    return conclusion;
}

TConclusionStatus TCompiledGraph::IVisitor::OnEnter(const TCompiledGraph::TNode& node) {
    YDB_LOG_VERIFY_OR_FAIL(node.GetProcessor(),
        {"event", "graph_node_without_processor"},
        {"id", node.GetIdentifier()});
    YDB_LOG_VERIFY_OR_FAIL(Visited.emplace(node.GetIdentifier()).second,
        {"event", "graph_visitor_enter_twice"},
        {"id", node.GetIdentifier()});
    YDB_LOG_VERIFY_OR_FAIL(Current.emplace(node.GetIdentifier()).second,
        {"event", "graph_visitor_enter_current_twice"},
        {"id", node.GetIdentifier()});
    return DoOnEnter(node);
}

TConclusionStatus TCompiledGraph::IVisitor::OnComeback(const TCompiledGraph::TNode& node, const std::vector<TColumnChainInfo>& readyInputs) {
    YDB_LOG_VERIFY_OR_FAIL(node.GetProcessor(),
        {"event", "graph_node_without_processor"},
        {"id", node.GetIdentifier()});
    YDB_LOG_VERIFY_OR_FAIL(Current.contains(node.GetIdentifier()),
        {"event", "graph_visitor_comeback_not_entered"},
        {"id", node.GetIdentifier()});
    return DoOnComeback(node, readyInputs);
}

void TCompiledGraph::TNode::CalcWeight(const IColumnResolver& /*resolver*/, const ui64 sumChildren) {
    Weight = Processor->GetWeight() + sumChildren;
}

}   // namespace NKikimr::NArrow::NSSA::NGraph::NExecution
