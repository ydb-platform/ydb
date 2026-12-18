#include "distinct_marker.h"
#include "assign_const.h"
#include "assign_internal.h"
#include "aggr_keys.h"
#include "filter.h"
#include "graph_optimization.h"
#include "header.h"
#include "index.h"
#include "original.h"
#include "reserve.h"
#include "stream_logic.h"

#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/library/arrow_kernels/operations.h>
#include <ydb/library/conclusion/verify/verify.h>
#include <ydb/library/formats/arrow/switch/switch_type.h>

#include <library/cpp/string_utils/quote/quote.h>
#include <memory>
#include <util/string/builder.h>
#include <util/string/escape.h>
#include <yql/essentials/core/arrow_kernels/request/request.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SSA_GRAPH_EXECUTION

namespace NKikimr::NArrow::NSSA::NGraph::NOptimization {

void TGraphNode::AddEdgeTo(TGraphNode* to, const ui32 resourceId) {
<<<<<<< HEAD
    AFL_VERIFY(OutputEdges.emplace(TAddress(to->GetIdentifier(), resourceId), to).second);
}

void TGraphNode::AddEdgeFrom(TGraphNode* from, const ui32 resourceId) {
    AFL_VERIFY(InputEdges.emplace(TAddress(from->GetIdentifier(), resourceId), from).second);
}

void TGraphNode::RemoveEdgeTo(const ui32 identifier, const ui32 resourceId) {
    AFL_VERIFY(OutputEdges.erase(TAddress(identifier, resourceId)));
}

void TGraphNode::RemoveEdgeFrom(const ui32 identifier, const ui32 resourceId) {
    AFL_VERIFY(InputEdges.erase(TAddress(identifier, resourceId)));
=======
    YDB_LOG_VERIFY_OR_THROW(OutputEdges.emplace(TAddress(to->GetIdentifier(), resourceId), to).second);
}

void TGraphNode::AddEdgeFrom(TGraphNode* from, const ui32 resourceId) {
    YDB_LOG_VERIFY_OR_THROW(InputEdges.emplace(TAddress(from->GetIdentifier(), resourceId), from).second);
}

void TGraphNode::RemoveEdgeTo(const ui32 identifier, const ui32 resourceId) {
    YDB_LOG_VERIFY_OR_THROW(OutputEdges.erase(TAddress(identifier, resourceId)));
}

void TGraphNode::RemoveEdgeFrom(const ui32 identifier, const ui32 resourceId) {
    YDB_LOG_VERIFY_OR_THROW(InputEdges.erase(TAddress(identifier, resourceId)));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
}

bool TGraphNode::HasEdgeFrom(const ui32 nodeId, const ui32 resourceId) const {
    return InputEdges.contains(TAddress(nodeId, resourceId));
}

bool TGraphNode::HasEdgeTo(const ui32 nodeId, const ui32 resourceId) const {
    return OutputEdges.contains(TAddress(nodeId, resourceId));
}

bool TGraph::HasEdge(const TGraphNode* from, const TGraphNode* to, const ui32 resourceId) const {
    const bool hasEdgeTo = from->HasEdgeTo(to->GetIdentifier(), resourceId);
    const bool hasEdgeFrom = to->HasEdgeFrom(from->GetIdentifier(), resourceId);
<<<<<<< HEAD
    AFL_VERIFY(hasEdgeTo == hasEdgeFrom)("from", hasEdgeFrom)("to", hasEdgeTo);
=======
    YDB_LOG_VERIFY_OR_THROW(hasEdgeTo == hasEdgeFrom,
        {"from", hasEdgeFrom},
        {"to", hasEdgeTo});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return hasEdgeFrom;
}

void TGraph::AddEdge(TGraphNode* from, TGraphNode* to, const ui32 resourceId) {
    from->AddEdgeTo(to, resourceId);
    to->AddEdgeFrom(from, resourceId);
}

void TGraph::RemoveEdge(TGraphNode* from, TGraphNode* to, const ui32 resourceId) {
    from->RemoveEdgeTo(to->GetIdentifier(), resourceId);
    to->RemoveEdgeFrom(from->GetIdentifier(), resourceId);
}

void TGraph::RemoveNode(const ui32 idenitifier) {
    auto it = Nodes.find(idenitifier);
<<<<<<< HEAD
    AFL_VERIFY(it != Nodes.end());
=======
    YDB_LOG_VERIFY_OR_THROW(it != Nodes.end());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    for (auto&& i : it->second->GetInputEdges()) {
        i.second->RemoveEdgeTo(it->second->GetIdentifier(), i.first.GetResourceId());
    }
    for (auto&& i : it->second->GetOutputEdges()) {
        i.second->RemoveEdgeFrom(it->second->GetIdentifier(), i.first.GetResourceId());
    }
    Nodes.erase(it);
}

TGraph::TGraph(const IColumnResolver& resolver, const bool reserveIndexMemory)
    : ReserveIndexMemory(reserveIndexMemory)
    , Resolver(resolver) {
}

TConclusionStatus TGraph::Initialize(std::vector<std::shared_ptr<IResourceProcessor>>&& processors) {
    NextResourceId = 0;
    for (auto&& i : processors) {
        for (auto&& input : i->GetInput()) {
            NextResourceId = std::max<ui32>(NextResourceId, input.GetColumnId());
        }
        for (auto&& input : i->GetOutput()) {
            NextResourceId = std::max<ui32>(NextResourceId, input.GetColumnId());
        }
    }
    ++NextResourceId;
    for (auto&& i : processors) {
        auto node = AddNode(i);
        for (auto&& output : i->GetOutput()) {
<<<<<<< HEAD
            AFL_VERIFY(Producers.emplace(output.GetColumnId(), node.get()).second);
=======
            // Grouping replaces key arrays while retaining their public column ids.
            // Keep their original producers for the aggregation inputs and source optimizations.
            if (replacesInput(*i, output.GetColumnId())) {
                continue;
            }
            // The program assigns every resource once.
            YDB_LOG_VERIFY_OR_FAIL(Producers.emplace(output.GetColumnId(), node.get()).second,
                {"event", "program_resource_assigned_twice"},
                {"resource_id", output.GetColumnId()},
                {"processor", i->GetProcessorType()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        for (auto&& input : i->GetInput()) {
            if (Producers.find(input.GetColumnId()) != Producers.end()) {
                continue;
            }
            const TString name = Resolver.GetColumnName(input.GetColumnId(), true);

            const IDataSource::TDataAddress dataAddr(
                input.GetColumnId(), Resolver.GetColumnName(input.GetColumnId()), NAccessor::NSubColumns::TCanonicalSubColumnName{});
            auto inputFetcher = AddNode(std::make_shared<TOriginalColumnDataProcessor>(input.GetColumnId(), dataAddr));
<<<<<<< HEAD
            //            AFL_VERIFY(Producers.emplace(input.GetColumnId(), inputFetcher.get()).second);

            auto nodeInputAssembler =
                AddNode(std::make_shared<TOriginalColumnAccessorProcessor>(input.GetColumnId(), input.GetColumnId(), dataAddr));
            AFL_VERIFY(Producers.emplace(input.GetColumnId(), nodeInputAssembler.get()).second);
            AddEdge(inputFetcher.get(), nodeInputAssembler.get(), input.GetColumnId());
        }
    }
    for (auto&& [_, i] : Nodes) {
        for (auto&& p : i->GetProcessor()->GetInput()) {
            if (i->GetProcessor()->GetProcessorType() == EProcessorType::AssembleOriginalData ||
                i->GetProcessor()->GetProcessorType() == EProcessorType::FetchOriginalData) {
                continue;
            }
            auto node = GetProducerVerified(p.GetColumnId());
            AddEdge(node, i.get(), p.GetColumnId());
=======
            //            YDB_LOG_VERIFY_OR_THROW(Producers.emplace(input.GetColumnId(), inputFetcher.get()).second);

            auto nodeInputAssembler =
                AddNode(std::make_shared<TOriginalColumnAccessorProcessor>(input.GetColumnId(), input.GetColumnId(), dataAddr));
            Producers.emplace(input.GetColumnId(), nodeInputAssembler.get());
            AddEdge(inputFetcher.get(), nodeInputAssembler.get(), input.GetColumnId());
        }
    }
    THashMap<ui32, TGraphNode*> groupedKeyProducers;
    const auto connectInputs = [&](TGraphNode& node) -> TConclusionStatus {
        for (const auto& input : node.GetProcessor()->GetInput()) {
            const ui32 resourceId = input.GetColumnId();
            const auto it = groupedKeyProducers.find(resourceId);
            TGraphNode* producer = nullptr;
            if (it == groupedKeyProducers.end()) {
                const auto itProducer = Producers.find(resourceId);
                YDB_LOG_VERIFY_OR_FAIL(itProducer != Producers.end(),
                    {"event", "program_resource_without_producer"},
                    {"resource_id", resourceId},
                    {"node_id", node.GetIdentifier()});
                producer = itProducer->second;
            } else {
                producer = it->second;
            }
            AddEdge(producer, &node, resourceId);
        }
        return TConclusionStatus::Success();
    };
    for (auto&& [_, node] : Nodes) {
        if (node->Is(EProcessorType::Projection) || node->Is(EProcessorType::AssembleOriginalData) ||
            node->Is(EProcessorType::FetchOriginalData)) {
            continue;
        }
        if (const auto status = connectInputs(*node); status.IsFail()) {
            return status;
        }
        for (const auto& output : node->GetProcessor()->GetOutput()) {
            if (replacesInput(*node->GetProcessor(), output.GetColumnId())) {
                groupedKeyProducers[output.GetColumnId()] = node.get();
            }
        }
    }
    // Projection consumes the final values even when the wire program lists it before DISTINCT.
    for (auto&& [_, node] : Nodes) {
        if (node->Is(EProcessorType::Projection)) {
            if (const auto status = connectInputs(*node); status.IsFail()) {
                return status;
            }
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    }
    return TConclusionStatus::Success();
}

TConclusion<bool> TGraph::OptimizeConditionsForStream(TGraphNode* condNode) {
    if (condNode->GetProcessor()->GetProcessorType() != EProcessorType::StreamLogic) {
        return false;
    }
    if (condNode->GetOutputEdges().size() != 1) {
        return false;
    }
    auto* nodeOwner = condNode->GetOutputEdges().begin()->second;
    if (nodeOwner->GetProcessor()->GetProcessorType() != EProcessorType::StreamLogic) {
        return false;
    }
    auto streamChildrenCalc = condNode->GetProcessorAs<TStreamLogicProcessor>();
    auto streamOwnerCalc = nodeOwner->GetProcessorAs<TStreamLogicProcessor>();
    if (streamChildrenCalc->GetOperation() != streamOwnerCalc->GetOperation()) {
        return false;
    }
    for (auto&& [connectInfo, inputNode] : condNode->GetInputEdges()) {
        AddEdge(inputNode, nodeOwner, connectInfo.GetResourceId());
        nodeOwner->GetProcessor()->AddInput(connectInfo.GetResourceId());
    }
    nodeOwner->GetProcessor()->RemoveInput(condNode->GetOutputEdges().begin()->first.GetResourceId());
    RemoveNode(condNode->GetIdentifier());
    return true;
}

TConclusion<bool> TGraph::OptimizeForFetchSubColumns(TGraphNode* condNode) {
    if (!condNode->Is(EProcessorType::AssembleOriginalData)) {
        return false;
    }
    if (condNode->GetProcessorAs<TOriginalColumnAccessorProcessor>()->GetDataAddress().HasSubColumns()) {
        return false;
    }
    auto originalAssemble = condNode->GetProcessorAs<TOriginalColumnAccessorProcessor>();
    std::vector<TGraphNode*> removeTo;
    std::vector<ui32> removeResourceId;
    THashMap<TResourceAddress, TGraphNode*> resourceProducers;
    for (auto&& [_, i] : condNode->GetOutputEdges()) {
        if (!i->Is(EProcessorType::Calculation)) {
            continue;
        }
        auto addr = GetOriginalAddress(i);
        if (!addr) {
            continue;
        }
        if (!addr->GetSubColumnName()) {
            continue;
        }
<<<<<<< HEAD
        AFL_VERIFY(addr->GetColumnId() == originalAssemble->GetDataAddress().GetColumnId());
=======
        YDB_LOG_VERIFY_OR_FAIL(addr->GetColumnId() == originalAssemble->GetDataAddress().GetColumnId(),
            {"event", "sub_column_original_mismatch"},
            {"address_column", addr->GetColumnId()},
            {"assemble_column", originalAssemble->GetDataAddress().GetColumnId()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto it = resourceProducers.find(*addr);
        if (it == resourceProducers.end()) {
            const IDataSource::TDataAddress dataAddr(addr->GetColumnId(), Resolver.GetColumnName(addr->GetColumnId()), addr->GetSubColumnName());
            auto inputFetcher = AddNode(std::make_shared<TOriginalColumnDataProcessor>(addr->GetColumnId(), dataAddr));
            auto nodeInputAssembler =
                AddNode(std::make_shared<TOriginalColumnAccessorProcessor>(addr->GetColumnId(), addr->GetColumnId(), dataAddr));
            AddEdge(inputFetcher.get(), nodeInputAssembler.get(), addr->GetColumnId());
            it = resourceProducers.emplace(*addr, nodeInputAssembler.get()).first;
        }
        AddEdge(it->second, i, addr->GetColumnId());
        removeTo.emplace_back(i);
        removeResourceId.emplace_back(addr->GetColumnId());
    }
    ui32 idx = 0;
    for (auto&& i : removeTo) {
        RemoveEdge(condNode, i, removeResourceId[idx++]);
    }
    if (condNode->GetOutputEdges().empty()) {
        RemoveBranch(condNode, false);
    }
    return (bool)removeTo.size();
}

TConclusion<bool> TGraph::OptimizeMergeFetching(TGraphNode* baseNode) {
    if (!baseNode->GetOutputEdges().empty()) {
        return false;
    }
    if (FetchersMerged.contains(baseNode->GetIdentifier())) {
        return false;
    }
    auto nodes = GetBranch(baseNode, true);
    std::vector<TGraphNode*> dataAddresses;
    std::vector<TGraphNode*> indexes;
    std::vector<TGraphNode*> headers;
    for (auto&& i : nodes) {
        if (!i.second->Is(EProcessorType::FetchOriginalData)) {
            continue;
        }
        if (!i.second->AddOptimizerMarker(EOptimizerMarkers::FetchMerged)) {
            continue;
        }
        if (i.second->GetProcessorAs<TOriginalColumnDataProcessor>()->GetDataAddresses().size() +
                i.second->GetProcessorAs<TOriginalColumnDataProcessor>()->GetIndexContext().size() +
                i.second->GetProcessorAs<TOriginalColumnDataProcessor>()->GetHeaderContext().size() >
            1) {
            continue;
        }
        if (i.second->GetProcessorAs<TOriginalColumnDataProcessor>()->GetDataAddresses().size()) {
            dataAddresses.emplace_back(i.second);
        }
        if (i.second->GetProcessorAs<TOriginalColumnDataProcessor>()->GetIndexContext().size()) {
            indexes.emplace_back(i.second);
        }
        if (i.second->GetProcessorAs<TOriginalColumnDataProcessor>()->GetHeaderContext().size()) {
            headers.emplace_back(i.second);
        }
    }
    bool changed = false;
    TGraphNode* nodeFetch = nullptr;
    if (dataAddresses.size() > 1) {
        THashSet<ui32> columnIds;
        for (auto&& i : dataAddresses) {
            columnIds.emplace(i->GetProcessorAs<TOriginalColumnDataProcessor>()->GetOutputColumnIdOnce());
        }
        auto proc = std::make_shared<TOriginalColumnDataProcessor>(std::vector<ui32>(columnIds.begin(), columnIds.end()));
        for (auto&& i : dataAddresses) {
            for (auto&& addr : i->GetProcessorAs<TOriginalColumnDataProcessor>()->GetDataAddresses()) {
                proc->Add(addr.second);
            }
        }
        nodeFetch = AddNode(proc).get();
        FetchersMerged.emplace(nodeFetch->GetIdentifier());
        for (auto&& i : dataAddresses) {
            for (auto&& to : i->GetOutputEdges()) {
                AddEdge(nodeFetch, to.second, to.first.GetResourceId());
            }
            RemoveNode(i->GetIdentifier());
        }
        changed = true;
    } else if (dataAddresses.size() == 1) {
        nodeFetch = dataAddresses.front();
    }
    const auto attachReserveMemory = [&](TGraphNode* fetchNode) -> TConclusionStatus {
        std::shared_ptr<IMemoryCalculationPolicy> policy;
        if (baseNode->Is(EProcessorType::Filter) || baseNode->Is(EProcessorType::DistinctMarker)) {
            policy = std::make_shared<TFilterCalculationPolicy>();
        } else if (baseNode->Is(EProcessorType::Projection)) {
            policy = std::make_shared<TFetchingCalculationPolicy>();
        }
<<<<<<< HEAD
        AFL_VERIFY(policy);
=======
        YDB_LOG_VERIFY_OR_FAIL(policy,
            {"event", "memory_reserve_for_unexpected_node"},
            {"node_id", baseNode->GetIdentifier()},
            {"processor", baseNode->GetProcessor()->GetProcessorType()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto reserveMemory = std::make_shared<TReserveMemoryProcessor>(*fetchNode->GetProcessorAs<TOriginalColumnDataProcessor>(), policy);
        auto nodeReserve = AddNode(reserveMemory);
        nodeReserve->GetProcessor()->AddOutput(0);
        fetchNode->GetProcessor()->AddInput(0);
        AddEdge(nodeReserve.get(), fetchNode, 0);
        changed = true;
        return TConclusionStatus::Success();
    };
    if (nodeFetch) {
        if (const auto status = attachReserveMemory(nodeFetch); status.IsFail()) {
            return status;
        }
    }

    if (indexes.size() + headers.size() > 1) {
        THashSet<ui32> columnIds;
        for (auto&& i : indexes) {
            columnIds.emplace(i->GetProcessorAs<TOriginalColumnDataProcessor>()->GetOutputColumnIdOnce());
        }
        for (auto&& i : headers) {
            columnIds.emplace(i->GetProcessorAs<TOriginalColumnDataProcessor>()->GetOutputColumnIdOnce());
        }
        auto proc = std::make_shared<TOriginalColumnDataProcessor>(std::vector<ui32>(columnIds.begin(), columnIds.end()));
        for (auto&& i : indexes) {
            for (auto&& addr : i->GetProcessorAs<TOriginalColumnDataProcessor>()->GetIndexContext()) {
                proc->Add(addr.second);
            }
        }
        for (auto&& i : headers) {
            for (auto&& addr : i->GetProcessorAs<TOriginalColumnDataProcessor>()->GetHeaderContext()) {
                proc->Add(addr.second);
            }
        }
        auto nodeFetch = AddNode(proc);
        for (auto&& i : indexes) {
            for (auto&& to : i->GetOutputEdges()) {
                AddEdge(nodeFetch.get(), to.second, to.first.GetResourceId());
            }
            RemoveNode(i->GetIdentifier());
        }
<<<<<<< HEAD
        for (auto&& i : headers) {
            for (auto&& to : i->GetOutputEdges()) {
                AddEdge(nodeFetch.get(), to.second, to.first.GetResourceId());
            }
            RemoveNode(i->GetIdentifier());
        }
        if (ReserveIndexMemory && !indexes.empty()) {
            attachReserveMemory(nodeFetch.get());
        }
        changed = true;
    } else if (ReserveIndexMemory && indexes.size() == 1 && headers.empty()) {
        attachReserveMemory(indexes.front());
=======
        if (ReserveIndexMemory) {
            if (const auto status = attachReserveMemory(nodeFetch.get()); status.IsFail()) {
                return status;
            }
        }
        changed = true;
    } else if (ReserveIndexMemory && indexes.size() == 1) {
        if (const auto status = attachReserveMemory(indexes.front()); status.IsFail()) {
            return status;
        }
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
    return changed;
}

namespace {

TGraphNode* GetSingleInputProducer(const TGraphNode* node, const ui32 resourceId) {
    TGraphNode* result = nullptr;
    for (const auto& [addr, inputNode] : node->GetInputEdges()) {
        if (addr.GetResourceId() != resourceId) {
            continue;
        }
        if (result) {
            return nullptr;
        }
        result = inputNode;
    }
    return result;
}

}   // namespace

TGraphNode* TGraph::FindSingleSubColumnJsonKeyFetch(TGraphNode* markerNode, const ui32 dataColumnId) const {
    const auto marker = markerNode->GetProcessorAs<TDistinctMarkerProcessor>();
    TGraphNode* calcNode = GetSingleInputProducer(markerNode, marker->GetKeyColumnId());
    if (!calcNode || !calcNode->Is(EProcessorType::Calculation)) {
        return nullptr;
    }
    const auto calc = calcNode->GetProcessorAs<TCalculationProcessor>();
    if (!calc->GetKernelLogic() || calc->GetKernelLogic()->GetClassName() != TGetJsonPath::GetClassNameStatic()) {
        return nullptr;
    }
    if (calc->GetInput().size() != 2 || calc->GetOutput().size() != 1) {
        return nullptr;
    }
    TGraphNode* pathNode = GetSingleInputProducer(calcNode, calc->GetInput()[1].GetColumnId());
    if (!pathNode || !pathNode->Is(EProcessorType::Const)) {
        return nullptr;
    }
    // The data input must be the dedicated single sub-column assembler produced by OptimizeForFetchSubColumns.
    TGraphNode* assembleNode = GetSingleInputProducer(calcNode, calc->GetInput()[0].GetColumnId());
    if (!assembleNode || !assembleNode->Is(EProcessorType::AssembleOriginalData)) {
        return nullptr;
    }
    const auto& assembleAddr = assembleNode->GetProcessorAs<TOriginalColumnAccessorProcessor>()->GetDataAddress();
    if (assembleAddr.GetColumnId() != dataColumnId || assembleAddr.GetSubColumnNames(false).size() != 1) {
        return nullptr;
    }
    TGraphNode* fetchNode = GetSingleInputProducer(assembleNode, dataColumnId);
    if (!fetchNode || !fetchNode->Is(EProcessorType::FetchOriginalData)) {
        return nullptr;
    }
    const auto fetchProc = fetchNode->GetProcessorAs<TOriginalColumnDataProcessor>();
    if (!fetchProc) {
        return nullptr;
    }
    const auto& fetchAddrs = fetchProc->GetDataAddresses();
    auto itAddr = fetchAddrs.find(dataColumnId);
    if (itAddr == fetchAddrs.end() || itAddr->second.GetSubColumnNames(false) != assembleAddr.GetSubColumnNames(false)) {
        return nullptr;
    }
    // Any other fetch of the same column (another JSON path, the whole column) would be merged with this one later
    // and inherit the dictionary-only flag: refuse unless this is the only fetch of the column.
    for (auto&& [_, n] : Nodes) {
        if (n.get() == fetchNode || !n->Is(EProcessorType::FetchOriginalData)) {
            continue;
        }
        const auto otherProc = n->GetProcessorAs<TOriginalColumnDataProcessor>();
        if (!otherProc) {
            return nullptr;
        }
        if (otherProc->GetDataAddresses().contains(dataColumnId)) {
            return nullptr;
        }
    }
    return fetchNode;
}

bool TGraph::SetDictionaryOnlyOnFetch(const ui32 columnId) {
    TGraphNode* producer = GetProducerVerified(columnId);
    for (const auto& [addr, inputNode] : producer->GetInputEdges()) {
        if (addr.GetResourceId() != columnId) {
            continue;
        }
        if (!inputNode->Is(EProcessorType::FetchOriginalData)) {
            break;
        }
        auto proc = inputNode->GetProcessorAs<TOriginalColumnDataProcessor>();
        if (proc) {
            const auto& addrs = proc->GetDataAddresses();
            auto it = addrs.find(columnId);
            if (it != addrs.end() && !it->second.GetUseDictionaryOnly()) {
                proc->SetDictionaryOnlyForColumn(columnId);
                return true;
            }
        }
        break;
    }
    return false;
}

// Strict: only allow dictionary-only when the entire request needs exactly one data column, and either:
// - aggregation: that column is a group key and every aggregate is SOME(columnId), or
// - distinct marker: a stateless DISTINCT marker on that single column, or on JsonValue(column, path) computed
//   over the dedicated single sub-column fetch of that column (the sub-column dictionary values are the DISTINCT domain).
TConclusion<bool> TGraph::OptimizeForFetchDictionaryOnly(TGraphNode* node, const THashSet<ui32>& requiredDataColumnIds) {
    if (requiredDataColumnIds.size() != 1) {
        return false;
    }
    for (const auto& [_, graphNode] : Nodes) {
        if (graphNode->Is(EProcessorType::Filter)) {
            return false;
        }
    }

    const ui32 columnId = *requiredDataColumnIds.begin();

    if (node->Is(EProcessorType::DistinctMarker)) {
        const auto distinctMarker = node->GetProcessorAs<TDistinctMarkerProcessor>();
        if (!distinctMarker) {
            return false;
        }
        if (distinctMarker->GetKeyColumnId() != columnId) {
            TGraphNode* fetchNode = FindSingleSubColumnJsonKeyFetch(node, columnId);
            if (!fetchNode) {
                return false;
            }
            auto proc = fetchNode->GetProcessorAs<TOriginalColumnDataProcessor>();
            if (!proc) {
                return false;
            }
            const auto& addrs = proc->GetDataAddresses();
            auto it = addrs.find(columnId);
            if (it == addrs.end() || it->second.GetUseDictionaryOnly()) {
                // Already dictionary-only: report no graph change so the optimizer loop terminates.
                return false;
            }
            proc->SetDictionaryOnlyForColumn(columnId);
            return true;
        }
    } else if (node->Is(EProcessorType::Aggregation)) {
        const auto aggrProc = node->GetProcessorAs<NAggregation::TWithKeysAggregationProcessor>();
        if (!aggrProc) {
            return false;
        }

        // True only if *all* aggregations are exactly SOME(columnId)
        auto isKeyColumnOnlyUsedInSome = [aggrProc](const ui32 columnId) -> bool {
            bool usedInAggr = false;
            for (const auto& aggr : aggrProc->GetAggregations()) {
                // Every aggregation must be SOME with exactly one input
                if (aggr.GetAggregationId() != NAggregation::EAggregate::Some) {
                    return false;
                }
                const auto& inputs = aggr.GetInputs();
                if (inputs.size() != 1) {
                    return false;
                }
                if (inputs[0].GetColumnId() != columnId) {
                    return false;
                }
                usedInAggr = true;
            }
            return usedInAggr;
        };

        if (!isKeyColumnOnlyUsedInSome(columnId)) {
            return false;
        }

        THashSet<ui32> keyIds;
        for (const auto& k : aggrProc->GetAggregationKeys()) {
            keyIds.insert(k.GetColumnId());
        }
        if (!keyIds.contains(columnId)) {
            return false;
        }
    } else {
        return false;
    }

    return SetDictionaryOnlyOnFetch(columnId);
}

TConclusion<bool> TGraph::OptimizeIndexesToApply(TGraphNode* condNode) {
    if (condNode->GetProcessor()->GetProcessorType() != EProcessorType::CheckIndexData) {
        return false;
    }
    if (condNode->GetProcessorAs<TIndexCheckerProcessor>()->GetApplyToFilter()) {
        return false;
    }
    if (condNode->GetProcessor()->GetOutput().size() != 1) {
        return false;
    }
    if (condNode->GetOutputEdges().size() != 1) {
        return false;
    }
    const auto* dest = condNode->GetOutputEdges().begin()->second;
    if (dest->GetProcessor()->GetProcessorType() != EProcessorType::StreamLogic) {
        return false;
    }
    if (dest->GetProcessorAs<TStreamLogicProcessor>()->GetOperation() != NKernels::EOperation::And) {
        return false;
    }
    if (dest->GetOutputEdges().size() != 1) {
        return false;
    }
    const auto* destDest = dest->GetOutputEdges().begin()->second;
    if (destDest->GetProcessor()->GetProcessorType() == EProcessorType::Filter) {
        condNode->GetProcessorAs<TIndexCheckerProcessor>()->SetApplyToFilter();
        return true;
    }
    return false;
}

namespace {

bool IsFalseScalar(const arrow::Scalar& scalar) {
    if (!scalar.is_valid) {
        return false;
    }
    bool result = false;
    NArrow::SwitchType(scalar.type->id(), [&](const auto& type) {
        using TWrap = std::decay_t<decltype(type)>;
        using T = typename TWrap::T;
        using TScalar = typename arrow::TypeTraits<T>::ScalarType;
        const auto& typedScalar = static_cast<const TScalar&>(scalar);
        if constexpr (arrow::has_c_type<T>()) {
            result = (typedScalar.value == 0);
        }
        return true;
    });
    return result;
}

}   // namespace

bool TGraph::IsNonNullableIndexPredicate(const TGraphNode* node) const {
    if (!node->Is(EProcessorType::Calculation)) {
        return false;
    }
    const auto calc = node->GetProcessorAs<TCalculationProcessor>();
    if (!calc->GetKernelLogic() || !calc->GetKernelLogic()->IsResultNonNullableForNonNullableInputs() || calc->GetInput().size() != 2) {
        return false;
    }
    const auto* data = GetProducerVerified(calc->GetInput()[0].GetColumnId());
    const auto* secondInput = GetProducerVerified(calc->GetInput()[1].GetColumnId());
    if (!data->Is(EProcessorType::AssembleOriginalData) || data->GetProcessor()->HasSubColumns() ||
        !Resolver.IsColumnNotNull(data->GetProcessorAs<TOriginalColumnAccessorProcessor>()->GetDataAddress().GetColumnId()) ||
        !secondInput->Is(EProcessorType::Const)) {
        return false;
    }
    const auto scalar = secondInput->GetProcessorAs<TConstProcessor>()->GetScalarConstant();
    return scalar && scalar->is_valid;
}

bool TGraph::CanUseIndexDenyAsFalse(const TGraphNode* node) const {
    if (node->GetOutputEdges().size() != 1) {
        return false;
    }
    if (IsNonNullableIndexPredicate(node)) {
        return true;
    }
    const auto* consumer = node->GetOutputEdges().begin()->second;
    if (consumer->Is(EProcessorType::Filter)) {
        return true;
    }
    if (consumer->Is(EProcessorType::Calculation)) {
        const auto calc = consumer->GetProcessorAs<TCalculationProcessor>();
        if (!calc->GetKernelLogic() || !calc->GetKernelLogic()->GetYqlOperationId() ||
            (NYql::TKernelRequestBuilder::EBinaryOp)*calc->GetKernelLogic()->GetYqlOperationId() !=
                NYql::TKernelRequestBuilder::EBinaryOp::Coalesce ||
            calc->GetInput().size() != 2 ||
            calc->GetInput()[0].GetColumnId() != node->GetOutputEdges().begin()->first.GetResourceId()) {
            return false;
        }
        const auto* fallback = GetProducerVerified(calc->GetInput()[1].GetColumnId());
        if (!fallback->Is(EProcessorType::Const)) {
            return false;
        }
        const auto scalar = fallback->GetProcessorAs<TConstProcessor>()->GetScalarConstant();
        return scalar && IsFalseScalar(*scalar);
    }
    if (!consumer->Is(EProcessorType::StreamLogic)) {
        return false;
    }
    const auto operation = consumer->GetProcessorAs<TStreamLogicProcessor>()->GetOperation();
    return (operation == NKernels::EOperation::And || operation == NKernels::EOperation::Or) &&
        CanUseIndexDenyAsFalse(consumer);
}

std::optional<TResourceAddress> TGraph::GetOriginalAddress(TGraphNode* condNode) const {
    if (condNode->GetProcessor()->GetProcessorType() == EProcessorType::AssembleOriginalData) {
        const auto proc = condNode->GetProcessorAs<TOriginalColumnAccessorProcessor>();
        if (proc->GetDataAddress().GetSubColumnNames(true).size() > 1) {
            return std::nullopt;
        }
        return TResourceAddress(proc->GetDataAddress().GetColumnId(), *proc->GetDataAddress().GetSubColumnNames(true).begin());
    } else if (condNode->GetProcessor()->GetProcessorType() == EProcessorType::Calculation) {
        const auto proc = condNode->GetProcessorAs<TCalculationProcessor>();
        if (!proc->GetKernelLogic()) {
            return std::nullopt;
        }
        if (const auto inputIdx = proc->GetKernelLogic()->GetOriginalAddressFromInput()) {
            if (proc->GetInput().size() <= *inputIdx) {
                return std::nullopt;
            }
            return GetOriginalAddress(GetProducerVerified(proc->GetInput()[*inputIdx].GetColumnId()));
        }
        if (proc->GetKernelLogic()->GetClassName() == TGetJsonPath::GetClassNameStatic()) {
        } else if (proc->GetKernelLogic()->GetClassName() == TExistsJsonPath::GetClassNameStatic()) {
        } else {
            return std::nullopt;
        }
        if (proc->GetInput().size() != 2) {
            return std::nullopt;
        }
        auto nodeData = GetProducerVerified(proc->GetInput()[0].GetColumnId());
        auto nodePath = GetProducerVerified(proc->GetInput()[1].GetColumnId());
        if (nodeData->GetProcessor()->GetOutput().size() != 1) {
            return std::nullopt;
        }
        if (!nodeData->Is(EProcessorType::AssembleOriginalData)) {
            return std::nullopt;
        }
        if (!nodePath->Is(EProcessorType::Const)) {
            return std::nullopt;
        }
        auto constProc = nodePath->GetProcessorAs<TConstProcessor>();
        if (constProc->GetScalarConstant()->type->id() == arrow::utf8()->id() ||
            constProc->GetScalarConstant()->type->id() == arrow::binary()->id()) {
            const auto path = constProc->GetScalarConstant()->ToString();
            if (!NAccessor::NSubColumns::IsValidSubcolumnPath(path)) {
                return std::nullopt;
            }
            return TResourceAddress(nodeData->GetProcessor()->GetOutput()[0].GetColumnId(),
                NAccessor::NSubColumns::TCanonicalSubColumnName::Parse(path));
        } else {
            return std::nullopt;
        }
    } else {
        return std::nullopt;
    }
}

TConclusion<bool> TGraph::OptimizeConditionsForIndexes(TGraphNode* condNode) {
    if (condNode->GetProcessor()->GetProcessorType() != EProcessorType::Calculation) {
        return false;
    }
    if (IndexesConstructed.contains(condNode->GetIdentifier())) {
        return false;
    }
    auto calc = condNode->GetProcessorAs<TCalculationProcessor>();
    if (!calc->GetKernelLogic()) {
        return false;
    }
    if (condNode->GetProcessor()->GetInput().size() != 2 || !calc->GetKernelLogic()->IsBoolInResult()) {
        return false;
    }
    auto indexChecker = calc->GetKernelLogic()->GetIndexCheckerOperation();
    if (!indexChecker) {
        return false;
    }
    if (!CanUseIndexDenyAsFalse(condNode)) {
        return false;
    }
    auto dataNode = GetProducerVerified(calc->GetInput().front().GetColumnId());
    auto constNode = GetProducerVerified(calc->GetInput().back().GetColumnId());
    if (constNode->GetProcessor()->GetProcessorType() != EProcessorType::Const) {
        return false;
    }
    std::optional<TResourceAddress> dataAddr = GetOriginalAddress(dataNode);
    if (!dataAddr) {
        return false;
    }
    auto* dest = condNode->GetOutputEdges().begin()->second;
    const ui32 destResourceId = condNode->GetOutputEdges().begin()->first.GetResourceId();
    if (!IndexesConstructed.emplace(condNode->GetIdentifier()).second) {
        return false;
    }
    RemoveEdge(condNode, dest, destResourceId);

    const ui32 resourceIdxFetch = BuildNextResourceId();
    IDataSource::TFetchIndexContext indexContext(
        dataAddr->GetColumnId(), IDataSource::TFetchIndexContext::TOperationsBySubColumn().Add(dataAddr->GetSubColumnName(), *indexChecker));
    auto indexFetchProc = std::make_shared<TOriginalColumnDataProcessor>(resourceIdxFetch, indexContext);
    auto indexFetchNode = AddNode(indexFetchProc);
    RegisterProducer(resourceIdxFetch, indexFetchNode.get());

    const ui32 resourceIdIndexToAnd = BuildNextResourceId();
    auto resolvedColumnName = Resolver.GetColumnName(dataAddr->GetColumnId(), false);
    IDataSource::TCheckIndexContext checkIndexContext(dataAddr->GetColumnId(), dataAddr->GetSubColumnName(), *indexChecker,
        resolvedColumnName.empty() ? "COLUMN_NAME_NOT_RESOLVED" : resolvedColumnName);
    auto indexCheckProc = std::make_shared<TIndexCheckerProcessor>(
        resourceIdxFetch, constNode->GetProcessor()->GetOutputColumnIdOnce(), checkIndexContext, resourceIdIndexToAnd);
    auto indexProcNode = AddNode(indexCheckProc);
    RegisterProducer(resourceIdIndexToAnd, indexProcNode.get());
    AddEdge(indexFetchNode.get(), indexProcNode.get(), resourceIdxFetch);
    AddEdge(constNode, indexProcNode.get(), constNode->GetProcessor()->GetOutputColumnIdOnce());

    const ui32 resourceIdEqToAnd = BuildNextResourceId();
    RegisterProducer(resourceIdEqToAnd, condNode);
    calc->SetOutputResourceIdOnce(resourceIdEqToAnd);

    auto andProcessor = std::make_shared<TStreamLogicProcessor>(
        TColumnChainInfo::BuildVector({ resourceIdEqToAnd, resourceIdIndexToAnd }), TColumnChainInfo(destResourceId), NKernels::EOperation::And);
    auto andNode = AddNode(andProcessor);
    AddEdge(andNode.get(), dest, destResourceId);

    AddEdge(indexProcNode.get(), andNode.get(), resourceIdIndexToAnd);
    AddEdge(condNode, andNode.get(), resourceIdEqToAnd);
    ResetProducer(destResourceId, andNode.get());
    return true;
}

TConclusion<bool> TGraph::OptimizeConditionsForHeadersCheck(TGraphNode* condNode) {
    if (condNode->GetProcessor()->GetProcessorType() != EProcessorType::Calculation) {
        return false;
    }
    if (condNode->GetProcessor()->GetInput().empty()) {
        return false;
    }
    auto calc = condNode->GetProcessorAs<TCalculationProcessor>();
    if (condNode->GetOutputEdges().size() != 1) {
        return false;
    }
    auto* dest = condNode->GetOutputEdges().begin()->second;
    const ui32 destResourceId = condNode->GetOutputEdges().begin()->first.GetResourceId();
    if (!calc->GetKernelLogic() || !calc->GetKernelLogic()->IsBoolInResult()) {
        return false;
    }
    auto* node = GetProducerVerified(condNode->GetProcessor()->GetInput()[0].GetColumnId());
    std::optional<TResourceAddress> dataAddr = GetOriginalAddress(node);
    if (!dataAddr) {
        return false;
    }
    if (!dataAddr->GetSubColumnName()) {
        return false;
    }

    if (!HeaderCheckConstructed.emplace(condNode->GetIdentifier()).second) {
        return false;
    }
    RemoveEdge(condNode, dest, destResourceId);

    const ui32 resourceIdxFetch = BuildNextResourceId();
    IDataSource::TFetchHeaderContext headerContext(dataAddr->GetColumnId(), { dataAddr->GetSubColumnName() });
    auto indexFetchProc = std::make_shared<TOriginalColumnDataProcessor>(resourceIdxFetch, headerContext);
    auto indexFetchNode = AddNode(indexFetchProc);
    RegisterProducer(resourceIdxFetch, indexFetchNode.get());

    const ui32 resourceIdIndexToAnd = BuildNextResourceId();
    IDataSource::TCheckHeaderContext checkHeaderContext(dataAddr->GetColumnId(), dataAddr->GetSubColumnName());
    auto indexCheckProc = std::make_shared<THeaderCheckerProcessor>(resourceIdxFetch, checkHeaderContext, resourceIdIndexToAnd);
    auto indexProcNode = AddNode(indexCheckProc);
    RegisterProducer(resourceIdIndexToAnd, indexProcNode.get());
    AddEdge(indexFetchNode.get(), indexProcNode.get(), resourceIdxFetch);

    const ui32 resourceIdEqToAnd = BuildNextResourceId();
    RegisterProducer(resourceIdEqToAnd, condNode);
    calc->SetOutputResourceIdOnce(resourceIdEqToAnd);

    auto andProcessor = std::make_shared<TStreamLogicProcessor>(
        TColumnChainInfo::BuildVector({ resourceIdEqToAnd, resourceIdIndexToAnd }), TColumnChainInfo(destResourceId), NKernels::EOperation::And);
    auto andNode = AddNode(andProcessor);
    AddEdge(andNode.get(), dest, destResourceId);

    AddEdge(indexProcNode.get(), andNode.get(), resourceIdIndexToAnd);
    AddEdge(condNode, andNode.get(), resourceIdEqToAnd);
    ResetProducer(destResourceId, andNode.get());
    return true;
}

TConclusion<bool> TGraph::OptimizeFilterWithCoalesce(TGraphNode* cNode) {
    if (cNode->GetProcessor()->GetProcessorType() != EProcessorType::Calculation) {
        return false;
    }
    const auto calc = cNode->GetProcessorAs<TCalculationProcessor>();
    if (!calc->GetKernelLogic()->GetYqlOperationId()) {
        return false;
    }
    if ((NYql::TKernelRequestBuilder::EBinaryOp)*calc->GetKernelLogic()->GetYqlOperationId() !=
        NYql::TKernelRequestBuilder::EBinaryOp::Coalesce) {
        return false;
    }
    if (cNode->GetOutputEdges().size() != 1) {
        return false;
    }
    if (calc->GetInput().size() != 2) {
        return TConclusionStatus::Fail("incorrect coalesce incoming columns (!= 2) : " + ::ToString(calc->GetInput().size()));
    }
    TGraphNode* dataNode = GetProducerVerified(calc->GetInput()[0].GetColumnId());
    TGraphNode* argNode = GetProducerVerified(calc->GetInput()[1].GetColumnId());
    if (argNode->GetProcessor()->GetProcessorType() != EProcessorType::Const) {
        return false;
    }
    auto scalar = argNode->GetProcessorAs<TConstProcessor>()->GetScalarConstant();
    if (!scalar) {
        return TConclusionStatus::Fail("coalesce with null arg is impossible");
    }

    auto* nextNode = cNode->GetOutputEdges().begin()->second;
<<<<<<< HEAD
    if (nextNode->GetProcessor()->GetProcessorType() != EProcessorType::Filter) {
        if (nextNode->GetProcessor()->GetProcessorType() != EProcessorType::StreamLogic) {
            return false;
        }
        const auto outputCalc = nextNode->GetProcessorAs<TStreamLogicProcessor>();
=======
    // NULL and false are interchangeable only when the entire AND chain is used
    // as a filter. NOT, XOR and projected results must retain COALESCE.
    auto* filterNode = nextNode;
    while (!filterNode->Is(EProcessorType::Filter)) {
        if (!filterNode->Is(EProcessorType::ShortCircuitLogic)) {
            return false;
        }
        const auto outputCalc = filterNode->GetProcessorAs<TShortCircuitLogicProcessor>();
>>>>>>> fed2e1fb934 (coalesce optimizator has been fixed (#63620))
        if (outputCalc->GetOperation() != NKernels::EOperation::And) {
            return false;
        }
        if (filterNode->GetOutputEdges().size() != 1) {
            return false;
        }
        filterNode = filterNode->GetOutputEdges().begin()->second;
    }
    if (!CanUseIndexDenyAsFalse(cNode)) {
        return false;
    }
    if (!IsFalseScalar(*scalar)) {
        return false;
    }
    nextNode->GetProcessor()->ExchangeInput(cNode->GetProcessor()->GetOutputColumnIdOnce(), dataNode->GetProcessor()->GetOutputColumnIdOnce());
    AddEdge(dataNode, nextNode, dataNode->GetProcessor()->GetOutputColumnIdOnce());
    RemoveNode(cNode->GetIdentifier());
    if (argNode->IsDisconnected()) {
        RemoveNode(argNode->GetIdentifier());
    }
    return true;
}

TConclusionStatus TGraph::Collapse() {
    bool hasChanges = true;
    //    Cerr << DebugJson() << Endl;

    std::vector<TGraphNode*> filters;
    for (auto&& [_, n] : Nodes) {
        if (n->Is(EProcessorType::Filter)) {
            filters.emplace_back(n.get());
        }
    }
    if (filters.size() > 1) {
        const ui32 finalResourceId = BuildNextResourceId();
        auto filterNode = AddNode(std::make_shared<TFilterProcessor>(finalResourceId));
        std::vector<ui32> inputs;
        std::vector<TGraphNode*> inputNodes;
        for (auto&& i : filters) {
            inputs.emplace_back(i->GetProcessor()->GetInputColumnIdOnce());
            inputNodes.emplace_back(GetProducerVerified(i->GetProcessor()->GetInputColumnIdOnce()));
            RemoveNode(i->GetIdentifier());
        }
        auto mergeNode = AddNode(std::make_shared<TStreamLogicProcessor>(
            TColumnChainInfo::BuildVector(inputs), TColumnChainInfo(finalResourceId), NKernels::EOperation::And));
        ui32 idx = 0;
        for (auto&& i : inputNodes) {
            AddEdge(i, mergeNode.get(), inputs[idx]);
            ++idx;
        }
        AddEdge(mergeNode.get(), filterNode.get(), finalResourceId);
        RegisterProducer(finalResourceId, mergeNode.get());
    }

    while (hasChanges) {
        hasChanges = false;
        for (auto&& [_, n] : Nodes) {
            {
                auto conclusion = OptimizeFilterWithCoalesce(n.get());
                if (conclusion.IsFail()) {
                    return conclusion;
                }
                if (*conclusion) {
                    hasChanges = true;
                    break;
                }
            }

            {
                auto conclusion = OptimizeConditionsForIndexes(n.get());
                if (conclusion.IsFail()) {
                    return conclusion;
                }
                if (*conclusion) {
                    hasChanges = true;
                    break;
                }
            }

            //            {
            //                auto conclusion = OptimizeConditionsForHeadersCheck(n.get());
            //                if (conclusion.IsFail()) {
            //                    return conclusion;
            //                }
            //                if (*conclusion) {
            //                    hasChanges = true;
            //                    break;
            //                }
            //            }

            {
                auto conclusion = OptimizeConditionsForStream(n.get());
                if (conclusion.IsFail()) {
                    return conclusion;
                }
                if (*conclusion) {
                    hasChanges = true;
                    break;
                }
            }
        }
    }

    hasChanges = true;
    while (hasChanges) {
        hasChanges = false;
        for (auto&& [_, n] : Nodes) {
            auto conclusion = OptimizeForFetchSubColumns(n.get());
            if (conclusion.IsFail()) {
                return conclusion;
            }
            if (*conclusion) {
                hasChanges = true;
                break;
            }
        }
    }

    THashSet<ui32> requiredDataColumnIds = CollectRequiredDataColumnIdsFromGraph();
    hasChanges = true;
    while (hasChanges) {
        hasChanges = false;
        for (auto&& [_, n] : Nodes) {
            auto conclusion = OptimizeForFetchDictionaryOnly(n.get(), requiredDataColumnIds);
            if (conclusion.IsFail()) {
                return conclusion;
            }
            if (*conclusion) {
                hasChanges = true;
                break;
            }
        }
    }

    {
        std::vector<TGraphNode*> nodesToOptimize;
        for (auto&& [_, n] : Nodes) {
            if (n->Is(EProcessorType::Filter) || n->Is(EProcessorType::DistinctMarker)) {
                nodesToOptimize.emplace_back(n.get());
            }
        }
        for (auto&& [_, n] : Nodes) {
            if (n->Is(EProcessorType::Projection)) {
                nodesToOptimize.emplace_back(n.get());
            }
        }
        for (auto&& i : nodesToOptimize) {
            auto conclusion = OptimizeMergeFetching(i);
            if (conclusion.IsFail()) {
                return conclusion;
            }
        }
    }

    return TConclusionStatus::Success();
}

class TFilterChain {
private:
    YDB_READONLY_DEF(std::vector<const TGraphNode*>, Nodes);
    ui64 Weight = 0;

public:
    TFilterChain(const std::vector<const TGraphNode*>& nodes)
        : Nodes(nodes) {
        for (auto&& i : nodes) {
            Weight += i->GetProcessor()->GetWeight();
        }
    }

    bool operator<(const TFilterChain& item) const {
        return Weight < item.Weight;
    }
};

TConclusion<std::shared_ptr<NExecution::TCompiledGraph>> TGraph::Compile() {
    return NExecution::TCompiledGraph::Build(*this, Resolver);
}

THashMap<ui32, TGraphNode*> TGraph::GetBranch(TGraphNode* from, const bool backOnly) const {
    THashMap<ui32, TGraphNode*> nodeIdsResult;
    THashMap<ui32, TGraphNode*> current;
    current.emplace(from->GetIdentifier(), from);
    nodeIdsResult.emplace(from->GetIdentifier(), from);
    while (current.size()) {
        THashMap<ui32, TGraphNode*> next;
        for (auto&& [_, i] : current) {
            for (auto&& [_, e] : i->GetInputEdges()) {
                if (nodeIdsResult.emplace(e->GetIdentifier(), e).second) {
                    next.emplace(e->GetIdentifier(), e);
                }
            }
            if (!backOnly) {
                for (auto&& [_, e] : i->GetOutputEdges()) {
                    if (nodeIdsResult.emplace(e->GetIdentifier(), e).second) {
                        next.emplace(e->GetIdentifier(), e);
                    }
                }
            }
        }
        current = next;
    }
    return nodeIdsResult;
}

void TGraph::RemoveBranch(TGraphNode* from, const bool backOnly) {
    const auto nodes = GetBranch(from, backOnly);
    for (auto&& i : nodes) {
        RemoveNode(i.first);
    }
}

THashSet<ui32> TGraph::CollectRequiredDataColumnIdsFromGraph() const {
    THashSet<ui32> columnIds;
    for (auto&& [_, node] : Nodes) {
        if (!node->Is(EProcessorType::FetchOriginalData)) {
            continue;
        }
        const auto proc = node->GetProcessorAs<TOriginalColumnDataProcessor>();
        for (const auto& [colId, _] : proc->GetDataAddresses()) {
            columnIds.insert(colId);
        }
    }
    return columnIds;
}

TString TResourceAddress::DebugString() const {
    if (SubColumnName) {
        return TStringBuilder() << "[" << ColumnId << "," << SubColumnName << "]";
    } else {
        return TStringBuilder() << "[" << ColumnId << "]";
    }
}

}   // namespace NKikimr::NArrow::NSSA::NGraph::NOptimization
