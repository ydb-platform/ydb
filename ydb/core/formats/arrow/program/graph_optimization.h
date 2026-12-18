#pragma once
#include "abstract.h"
#include "graph_execute.h"

#include <ydb/core/formats/arrow/accessor/sub_columns/sub_column_name.h>

#include <library/cpp/json/writer/json_value.h>
#include <util/digest/fnv.h>
#include <util/digest/numeric.h>
#include <yql/essentials/core/arrow_kernels/request/request.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NSSA {
class TCalculationProcessor;
}

namespace NKikimr::NArrow::NSSA::NGraph::NExecution {
class TCompiledGraph;
}

namespace NKikimr::NArrow::NSSA::NGraph::NOptimization {

class TResourceAddress {
private:
    YDB_READONLY(ui32, ColumnId, 0);
    NAccessor::NSubColumns::TCanonicalSubColumnName SubColumnName;

public:
    const NAccessor::NSubColumns::TCanonicalSubColumnName& GetSubColumnName() const {
        return SubColumnName;
    }

    TResourceAddress(const ui32 columnId, const NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName = {})
        : ColumnId(columnId)
        , SubColumnName(subColumnName) {
    }

    bool operator<(const TResourceAddress& item) const {
        return std::tie(ColumnId, SubColumnName) < std::tie(item.ColumnId, item.SubColumnName);
    }

    bool operator==(const TResourceAddress& item) const {
        return std::tie(ColumnId, SubColumnName) == std::tie(item.ColumnId, item.SubColumnName);
    }

    explicit operator size_t() const {
        if (SubColumnName) {
            return CombineHashes<ui64>(ColumnId, SubColumnName.GetHash());
        } else {
            return ColumnId;
        }
    }

    TString DebugString() const;
};

enum class EOptimizerMarkers {
    FetchMerged
};

class TGraphNode {
private:
    std::set<EOptimizerMarkers> OptimizerMarkers;
    YDB_READONLY(i64, Identifier, 0);
    YDB_READONLY_DEF(std::shared_ptr<IResourceProcessor>, Processor);
    class TAddress {
    private:
        YDB_READONLY(ui32, ResourceId, 0);
        YDB_READONLY(ui64, NodeId, 0);

    public:
        TAddress(const i64 nodeId, const ui32 resourceId)
            : ResourceId(resourceId)
            , NodeId(nodeId) {
        }

        TAddress AnotherNodeId(const i64 nodeId) const {
            return TAddress(ResourceId, nodeId);
        }

        bool operator<(const TAddress& item) const {
            return std::tie(ResourceId, NodeId) < std::tie(item.ResourceId, item.NodeId);
        }

        NJson::TJsonValue DebugJson() const {
            NJson::TJsonValue result = NJson::JSON_MAP;
            result.InsertValue("r", ResourceId);
            result.InsertValue("n", NodeId);
            return result;
        }
    };
    std::map<TAddress, TGraphNode*> InputEdges;
    std::map<TAddress, TGraphNode*> OutputEdges;

public:

    bool AddOptimizerMarker(const EOptimizerMarkers marker) {
        return OptimizerMarkers.emplace(marker).second;
    }

    bool HasOptimizerMarker(const EOptimizerMarkers marker) {
        return OptimizerMarkers.contains(marker);
    }

    void AddEdgeTo(TGraphNode* to, const ui32 resourceId);
    void AddEdgeFrom(TGraphNode* from, const ui32 resourceId);
    void RemoveEdgeTo(const ui32 identifier, const ui32 resourceId);
    void RemoveEdgeFrom(const ui32 identifier, const ui32 resourceId);
    bool HasEdgeFrom(const ui32 nodeId, const ui32 resourceId) const;
    bool HasEdgeTo(const ui32 nodeId, const ui32 resourceId) const;
    bool IsDisconnected() const {
        return InputEdges.empty() && OutputEdges.empty();
    }

    bool Is(const EProcessorType type) const {
        return GetProcessor()->GetProcessorType() == type;
    }

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        result.InsertValue("id", Identifier);
        auto& inputArr = result.InsertValue("input", NJson::JSON_ARRAY);
        for (auto&& i : InputEdges) {
            inputArr.AppendValue(i.first.DebugJson());
        }
        auto& outputArr = result.InsertValue("output", NJson::JSON_ARRAY);
        for (auto&& i : OutputEdges) {
            outputArr.AppendValue(i.first.DebugJson());
        }
        return result;
    }

    const std::map<TAddress, TGraphNode*>& GetInputEdges() const {
        return InputEdges;
    }

    const std::map<TAddress, TGraphNode*>& GetOutputEdges() const {
        return OutputEdges;
    }

    TGraphNode(const ui32 id, const std::shared_ptr<IResourceProcessor>& processor)
        : Identifier(id)
        , Processor(processor) {
<<<<<<< HEAD
        AFL_VERIFY(Processor);
=======
        YDB_LOG_VERIFY_OR_THROW(Processor);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    template <class TProcessor>
    std::shared_ptr<TProcessor> GetProcessorAs() const {
        return std::static_pointer_cast<TProcessor>(Processor);
    }
};

class TGraph {
private:
    ui32 NextResourceId = 0;
    THashSet<ui32> FetchersMerged;
    bool ReserveIndexMemory = false;
    const IColumnResolver& Resolver;
    std::map<ui64, std::shared_ptr<TGraphNode>> Nodes;
    THashMap<TResourceAddress, TGraphNode*> Producers;
    THashSet<ui32> IndexesConstructed;
    THashSet<ui32> HeaderCheckConstructed;
    ui32 NodeId = 0;
    TGraphNode* GetProducerVerified(const TResourceAddress& resourceId) const {
        auto it = Producers.find(resourceId);
<<<<<<< HEAD
        AFL_VERIFY(it != Producers.end());
=======
        YDB_LOG_VERIFY_OR_THROW(it != Producers.end());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return it->second;
    }
    std::optional<TResourceAddress> GetOriginalAddress(TGraphNode* condNode) const;
    bool IsNonNullableIndexPredicate(const TGraphNode* node) const;
    bool CanUseIndexDenyAsFalse(const TGraphNode* node) const;
    TConclusion<bool> OptimizeForFetchSubColumns(TGraphNode* condNode);
    TConclusion<bool> OptimizeConditionsForHeadersCheck(TGraphNode* condNode);

    TConclusion<bool> OptimizeConditionsForStream(TGraphNode* condNode);
    TConclusion<bool> OptimizeConditionsForIndexes(TGraphNode* condNode);
    TConclusion<bool> OptimizeIndexesToApply(TGraphNode* condNode);
    TConclusion<bool> OptimizeFilterWithCoalesce(TGraphNode* cNode);
    TConclusion<bool> OptimizeFilterWithAnd(TGraphNode* filterNode, TGraphNode* filterArg, const std::shared_ptr<TCalculationProcessor>& calc);
    TConclusion<bool> OptimizeMergeFetching(TGraphNode* baseNode);
    TConclusion<bool> OptimizeForFetchDictionaryOnly(TGraphNode* node, const THashSet<ui32>& requiredDataColumnIds);
    /** The DISTINCT marker key is `JsonValue(dataColumnId, const path)` computed over the dedicated single sub-column
     *  fetch of `dataColumnId` (built by OptimizeForFetchSubColumns), and no other fetch of `dataColumnId` exists.
     *  Returns that FetchOriginalData node, nullptr otherwise. Walks edges only: `Producers` is stale for sub-columns. */
    TGraphNode* FindSingleSubColumnJsonKeyFetch(TGraphNode* markerNode, const ui32 dataColumnId) const;
    /** Marks the FetchOriginalData node that feeds the producer of `columnId` as dictionary-only. */
    bool SetDictionaryOnlyOnFetch(const ui32 columnId);


    bool HasEdge(const TGraphNode* from, const TGraphNode* to, const ui32 resourceId) const;
    void AddEdge(TGraphNode* from, TGraphNode* to, const ui32 resourceId);
    void RemoveEdge(TGraphNode* from, TGraphNode* to, const ui32 resourceId);
    void RemoveNode(const ui32 idenitifier);
    THashMap<ui32, TGraphNode*> GetBranch(TGraphNode* from, const bool backOnly) const;
    void RemoveBranch(TGraphNode* from, const bool backOnly);
    /** Column ids that are fetched as data in the entire graph (all FetchOriginalData nodes). */
    THashSet<ui32> CollectRequiredDataColumnIdsFromGraph() const;
    [[nodiscard]] std::shared_ptr<TGraphNode> AddNode(const std::shared_ptr<IResourceProcessor>& processor) {
        auto result = std::make_shared<TGraphNode>(NodeId++, processor);
        Nodes.emplace(result->GetIdentifier(), result);
        return result;
    }

    NJson::TJsonValue DebugJson() const {
        NJson::TJsonValue result = NJson::JSON_MAP;
        auto& nodesArr = result.InsertValue("nodes", NJson::JSON_ARRAY);
        for (auto&& i : Nodes) {
            nodesArr.AppendValue(i.second->DebugJson());
        }
        return result;
    }

    [[nodiscard]] TConclusion<std::shared_ptr<NExecution::TCompiledGraph>> Compile();

    TConclusionStatus Collapse();

    void RegisterProducer(const TResourceAddress& resourceId, TGraphNode* node) {
<<<<<<< HEAD
        AFL_VERIFY(Producers.emplace(resourceId, node).second);
=======
        YDB_LOG_VERIFY_OR_THROW(Producers.emplace(resourceId, node).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    void ResetProducer(const TResourceAddress& resourceId, TGraphNode* node) {
        auto it = Producers.find(resourceId);
<<<<<<< HEAD
        AFL_VERIFY(it != Producers.end());
=======
        YDB_LOG_VERIFY_OR_THROW(it != Producers.end());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        it->second = node;
    }

    ui32 BuildNextResourceId() {
        return ++NextResourceId;
    }

    TGraph(const IColumnResolver& resolver, const bool reserveIndexMemory);
    // Builds the nodes and the edges of the wire program. A malformed program (a resource assigned twice, an argument
    // without a producer) is reported as a failed conclusion.
    [[nodiscard]] TConclusionStatus Initialize(std::vector<std::shared_ptr<IResourceProcessor>>&& processors);

public:
    const std::map<ui64, std::shared_ptr<TGraphNode>>& GetNodes() const {
        return Nodes;
    }

    class TBuilder {
    private:
        std::vector<std::shared_ptr<IResourceProcessor>> Processors;
        const IColumnResolver& Resolver;
        bool Finished = false;
        bool ReserveIndexMemory = false;

    public:
        TBuilder(const IColumnResolver& resolver)
            : Resolver(resolver) {
        }

        void Add(const std::shared_ptr<IResourceProcessor>& processor) {
<<<<<<< HEAD
            AFL_VERIFY(!Finished);
            Processors.emplace_back(processor);
        }

        void EnableIndexMemoryReserve() {
            AFL_VERIFY(!Finished);
=======
            YDB_LOG_VERIFY_OR_THROW(!Finished);
            Processors.emplace_back(processor);
        }

        void EnableDeduplication() {
            YDB_LOG_VERIFY_OR_THROW(!Finished);
            DeduplicationEnabled = true;
        }

        void EnableIndexMemoryReserve() {
            YDB_LOG_VERIFY_OR_THROW(!Finished);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            ReserveIndexMemory = true;
        }

        TConclusion<std::shared_ptr<NExecution::TCompiledGraph>> Finish() {
<<<<<<< HEAD
            AFL_VERIFY(!Finished);
            Finished = true;
            TGraph graph(std::move(Processors), Resolver, ReserveIndexMemory);
            graph.Collapse();
=======
            YDB_LOG_VERIFY_OR_THROW(!Finished);
            Finished = true;
            TGraph graph(Resolver, ReserveIndexMemory);
            if (auto status = graph.Initialize(std::move(Processors)); status.IsFail()) {
                return status;
            }
            if (auto status = graph.Collapse(DeduplicationEnabled); status.IsFail()) {
                return status;
            }
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return graph.Compile();
        }
    };
};

}   // namespace NKikimr::NArrow::NSSA::NGraph::NOptimization
