#include "max_tasks_graph.h"

#include <util/generic/map.h>
#include <util/generic/yexception.h>
#include <util/string/join.h>

#include <algorithm>
#include <numeric>
#include <set>
#include <tuple>

namespace NKikimr::NKqp {

namespace {
    // Task memory can grow during execution; reserve a bit more than the estimate.
    ui64 PlacementMemoryCost(ui64 memory) {
        return static_cast<ui64>(memory * 1.2);
    }

    size_t Total(const std::vector<size_t>& perNode) {
        return std::accumulate(perNode.begin(), perNode.end(), size_t{0});
    }
}

TMaxTasksGraph::TMaxTasksGraph(size_t maxChannelsCount, TTaskResourceEstimationParams estimationParams,
    bool enableRemoteColumnShardReadsForMap)
    : MaxChannelsCount(maxChannelsCount)
    , EstimationParams(estimationParams)
    , EnableRemoteColumnShardReadsForMap(enableRemoteColumnShardReadsForMap)
{}

void TMaxTasksGraph::AddNodes(const TVector<NKikimrKqp::TKqpNodeResources>& resourcesSnapshot) {
    YQL_ENSURE(!resourcesSnapshot.empty());

    Y_ENSURE(NodeIds.empty(), "AddNodes must be called on an empty graph");
    Y_ENSURE(Stages.empty(), "AddNodes must be called before any stages are added");

    for (const auto& node : resourcesSnapshot) {
        Y_ENSURE(NodeIds.emplace(node.GetNodeId(), NodeIdByIdx.size()).second);
        NodeIdByIdx.push_back(node.GetNodeId());
        NodeResources.push_back(TNodeResources{
            .RemainsMemory = node.GetTotalMemory() - node.GetUsedMemory(),
            .RemainsTasks = node.GetAvailableComputeActors(), // one task == one compute actor.
            .DataCenterId = node.GetKqpProxyNodeResources().GetDataCenterId(),
        });
    }

    CheckInvariants();
}

void TMaxTasksGraph::AddNode(TNodeId node) {
    Y_ENSURE(Stages.empty(), "AddNode must be called before any stages are added");

    if (!NodeIds.contains(node)) {
        NodeIds.emplace(node, NodeIdByIdx.size());
        NodeIdByIdx.push_back(node);
        NodeResources.emplace_back(); // no snapshot entry: zero budgets, fine for round-robin.
    }

    CheckInvariants();
}

void TMaxTasksGraph::AddStage(TStageInfo& stageInfo, EStageType type, const std::list<TStageId>& inputs, std::optional<TStageId> copyInput) {
    if (DeferGroups) {
        Y_ENSURE(DraftIds.emplace(stageInfo.Id, Drafts.size()).second);
        Drafts.push_back({&stageInfo, type, inputs, copyInput, {}});
        return;
    }

    TStage newStage;
    newStage.Info = &stageInfo;
    newStage.Type = type;
    newStage.Source = copyInput ? std::optional{StageIds.at(*copyInput)} : std::nullopt;

    Y_DEBUG_ABORT_UNLESS((newStage.Type == COPY) == newStage.Source.has_value());

    if (type == COPY) {
        const auto& prevStage = Stages.at(*newStage.Source);
        if (prevStage.Type == FIXED) {
            newStage.Type = FIXED;
        }
        if (prevStage.Source) {
            newStage.Source = prevStage.Source; // normalize to the group root.
        }
    }

    for (const auto& input : inputs) {
        newStage.Inputs.push_back(StageIds.at(input));
    }

    const TStageIdx newStageIdx = Stages.size();
    for (TStageIdx inputIdx : newStage.Inputs) {
        Stages.at(inputIdx).Outputs.push_back(newStageIdx);
    }

    // Group assignment: a follower joins its root's group, a root starts a new one.
    if (newStage.Source) {
        newStage.Group = Stages.at(*newStage.Source).Group;
        Groups.at(newStage.Group).Stages.push_back(newStageIdx);
    } else {
        newStage.Group = Groups.size();
        TGroup group;
        group.Root = newStageIdx;
        group.Fixed = (newStage.Type == FIXED);
        group.Stages.push_back(newStageIdx);
        Groups.push_back(std::move(group));
    }

    Y_ENSURE(StageIds.emplace(stageInfo.Id, newStageIdx).second);
    Stages.push_back(std::move(newStage));

    CheckInvariants();
}

TMaxTasksGraph::TNodeIdx TMaxTasksGraph::ResolveNodeIdx(TNodeId node) const {
    auto nodeIt = NodeIds.find(node);
    Y_ENSURE(nodeIt != NodeIds.end(), "Trying to add task to unknown node: " << node); // TODO: how can there be unknown nodes?
    return nodeIt->second;
}

void TMaxTasksGraph::AddTask(const TTask& task, std::optional<TNodeId> node) {
    if (DeferGroups) {
        Drafts.at(DraftIds.at(task.StageId)).Tasks.emplace_back(task.Id, node);
        return;
    }

    const TStageIdx stageIdx = StageIds.at(task.StageId);
    auto& stage = Stages.at(stageIdx);
    auto& group = Groups.at(stage.Group);

    const size_t columnIdx = stage.Tasks.size();
    stage.Tasks.push_back(task.Id);

    if (stageIdx == group.Root) {
        // The root defines the group's columns.
        Y_ENSURE(group.ColumnNodes.size() == columnIdx);
        if (node) {
            group.ColumnNodes.push_back(ResolveNodeIdx(*node)); // pinned column.
        } else {
            group.ColumnNodes.push_back(std::nullopt);          // free column, placed in DistributeTasksToNodes.
        }
    } else {
        // A follower task joins an existing column and inherits its node. Normally the `node` argument is nullopt for
        // copy tasks; the one exception is a stage that must run on a specific node regardless of the copy connection
        // (a buffer-actor write - see StageNeedsLocalPlacement). In that case pin the whole shared column, and require
        // it not to clash with an existing pin (e.g. the root being a scan already tied to a shard node).
        Y_ENSURE(columnIdx < group.ColumnNodes.size(), "follower stage has more tasks than its group root");
        if (node) {
            const TNodeIdx nodeIdx = ResolveNodeIdx(*node);
            auto& columnNode = group.ColumnNodes[columnIdx];
            Y_ENSURE(!columnNode || *columnNode == nodeIdx,
                "Cannot pin copy-group column " << columnIdx << " to node " << *node << ": already pinned to node "
                    << NodeIdByIdx[*columnNode]);
            columnNode = nodeIdx;
        }
    }

    CheckInvariants();
}

void TMaxTasksGraph::DeferPlacementGroups() {
    DeferGroups = true;
}

void TMaxTasksGraph::ResolveMapInputs(TKqpTasksGraph& graph) {
    if (!DeferGroups) {
        return;
    }

    using TConnection = NKqpProto::TKqpPhyConnection;
    using TShuffle = NKqpProto::TKqpPhyCnHashShuffle;

    const auto physicalStage = [&](TStageIdx stage) -> const NKqpProto::TKqpPhyStage& {
        const auto& info = *Drafts[stage].Info;
        return info.Meta.GetStage(info.Id);
    };
    const auto producer = [&](TStageIdx consumer, const TConnection& edge) {
        const auto id = graph.MakeStageId(Drafts[consumer].Info->Id.TxId, edge.GetStageIndex());
        return DraftIds.at(id);
    };
    const auto isLookupMap = [](const TConnection& edge) {
        return edge.HasDqSourceStreamLookup() &&
            edge.GetDqSourceStreamLookup().GetShuffleMode() == NKqpProto::TKqpPhyCnDqSourceStreamLookup_EShuffleMode_MAP;
    };
    std::vector<THashMap<ui32, size_t>> outputUses(Drafts.size());
    for (TStageIdx stage = 0; stage < Drafts.size(); ++stage) {
        for (const auto& edge : physicalStage(stage).GetInputs()) {
            ++outputUses[producer(stage, edge)][edge.GetOutputIndex()];
        }
        const auto& info = *Drafts[stage].Info;
        if (stage == 0 || info.Id.TxId != Drafts[stage - 1].Info->Id.TxId) {
            for (ui32 i = 0; i < info.Meta.Tx.Body->ResultsSize(); ++i) {
                const auto& edge = info.Meta.Tx.Body->GetResults(i).GetConnection();
                ++outputUses[producer(stage, edge)][edge.GetOutputIndex()];
            }
        }
    }

    struct TScanLayout {
        std::vector<std::optional<std::pair<TNodeId, size_t>>> Buckets;
        std::vector<ui32> KeyTypes;
        bool operator==(const TScanLayout&) const = default;
    };
    const size_t stageCount = Drafts.size();
    std::vector<std::optional<TScanLayout>> scans(stageCount);
    std::vector<std::vector<size_t>> shardOrdinals(stageCount);
    std::vector<bool> columnReads(stageCount);
    std::vector<bool> fixed(stageCount);
    std::vector<std::optional<size_t>> externalCapacity(stageCount);
    std::vector<std::vector<std::optional<TNodeId>>> pins(stageCount);
    std::vector<std::optional<TStageIdx>> transformSources(stageCount);
    std::vector<TStageIdx> transformRoots(stageCount);
    std::vector<std::vector<TStageIdx>> transformGroups(stageCount);
    for (TStageIdx stage = 0; stage < stageCount; ++stage) {
        const auto& draft = Drafts[stage];
        const auto& meta = draft.Info->Meta;
        const auto& physical = physicalStage(stage);
        const bool gathers = std::ranges::any_of(physical.GetInputs(), [](const auto& edge) {
            if (edge.HasDqSourceStreamLookup()) {
                const auto mode = edge.GetDqSourceStreamLookup().GetShuffleMode();
                return mode == NKqpProto::TKqpPhyCnDqSourceStreamLookup_EShuffleMode_DEFAULT ||
                    mode == NKqpProto::TKqpPhyCnDqSourceStreamLookup_EShuffleMode_OFF;
            }
            return edge.HasUnionAll() || edge.HasMerge();
        });
        const bool inputless = physical.InputsSize() == 0 && physical.SourcesSize() == 0;
        const bool hardConstraint = draft.Type == FIXED || gathers || inputless || physical.GetIsSinglePartition() ||
            physical.GetIsEffectsStage() || meta.IsCsWriteAffinitySink();
        if (!hardConstraint && physical.SourcesSize() == 1 && physical.GetSources(0).HasExternalSource()) {
            externalCapacity[stage] = physical.GetSources(0).GetExternalSource().GetPartitionedTaskParams().size();
        }
        fixed[stage] = hardConstraint || (meta.TasksType != TStageInfoMeta::COMPUTE_TASKS && !externalCapacity[stage]);
        if (std::ranges::any_of(draft.Tasks, [](const auto& task) { return task.second.has_value(); })) {
            for (const auto& task : draft.Tasks) {
                pins[stage].push_back(task.second);
            }
            std::ranges::sort(pins[stage]);
        }
        // These transforms pair tasks positionally. Their producer and every
        // follower must agree on count and placement before a map can join them.
        auto& transformRoot = transformRoots[stage];
        transformRoot = stage;
        if (draft.CopyInput) {
            const auto source = DraftIds.at(*draft.CopyInput);
            for (const auto& edge : physical.GetInputs()) {
                if ((edge.HasStreamLookup() || edge.HasVectorResolve() || edge.HasSequencer()) &&
                    producer(stage, edge) == source) {
                    transformSources[stage] = source;
                    transformRoot = transformRoots[source];
                    break;
                }
            }
        }
        transformGroups[transformRoot].push_back(stage);

        columnReads[stage] = meta.TasksType == TStageInfoMeta::SCAN_TASKS && meta.ColumnTableInfoPtr != nullptr;
        if (!columnReads[stage] || !physical.GetIsShuffleEliminated() || !meta.Tx.Body->EnableShuffleElimination()) {
            continue;
        }
        const auto& table = meta.ColumnTableInfoPtr->Description;
        const auto& sharding = table.GetSharding();
        if (!sharding.HasHashSharding() || !sharding.ColumnShardsSize() ||
            sharding.GetHashSharding().GetFunction() != NKikimrSchemeOp::TColumnTableSharding::THashSharding::HASH_FUNCTION_CONSISTENCY_64 ||
            sharding.GetHashSharding().TabletsForConsistencySize() ||
            sharding.ColumnShardsSize() != table.GetColumnShardCount()) {
            continue;
        }

        auto& layout = scans[stage].emplace();
        layout.Buckets.resize(sharding.ColumnShardsSize());
        shardOrdinals[stage].resize(sharding.ColumnShardsSize());
        for (const auto& column : sharding.GetHashSharding().GetColumns()) {
            layout.KeyTypes.push_back(meta.TableConstInfo->Columns.at(column).Type.GetTypeId());
        }
        THashMap<ui64, size_t> bucketByShard;
        for (size_t bucket = 0; bucket < layout.Buckets.size(); ++bucket) {
            bucketByShard.emplace(sharding.GetColumnShards(bucket), bucket);
        }
        THashMap<TNodeId, size_t> slotsPerNode;
        for (const auto& [id, node] : draft.Tasks) {
            Y_ENSURE(node, "ColumnShard scan task has no node");
            ++slotsPerNode[*node];
        }
        THashMap<TNodeId, size_t> nextShard;
        for (const auto& [shard, partition] : meta.PrunedPartitions.at(0)) {
            const auto node = graph.GetMeta().ShardIdToNodeId.at(shard);
            const auto bucket = bucketByShard.at(shard);
            const auto ordinal = nextShard[node]++;
            shardOrdinals[stage][bucket] = ordinal;
            layout.Buckets[bucket] = std::pair{node, ordinal % slotsPerNode.at(node)};
        }
    }

    const auto tryAlignScan = [&](TStageIdx scan, TStageIdx anchor, bool apply = true) {
        if (!scans[scan] || !scans[anchor]) {
            return false;
        }
        const auto& layout = *scans[scan];
        const auto& required = *scans[anchor];
        if (Drafts[scan].Tasks.size() == Drafts[anchor].Tasks.size() && layout == required) {
            return true;
        }
        // The draft already contains any scan override. Grow from that count only
        // if the scan is exclusive and the additional slots preserve its layout.
        const auto limit = Drafts[scan].Info->Meta.Tx.Body->GetMaxTasksPerStage();
        if (outputUses[scan].size() != 1 || outputUses[scan].begin()->second != 1 ||
            transformGroups[transformRoots[scan]].size() != 1 || Drafts[scan].Tasks.size() >= Drafts[anchor].Tasks.size() ||
            (limit && Drafts[anchor].Tasks.size() > limit) || layout.KeyTypes != required.KeyTypes ||
            layout.Buckets.size() != required.Buckets.size()) {
            return false;
        }

        THashMap<TNodeId, size_t> shardCounts;
        THashMap<TNodeId, size_t> currentSlots;
        TMap<TNodeId, size_t> requiredSlots;
        for (const auto& pin : pins[scan]) {
            ++currentSlots[*pin];
        }
        for (const auto& pin : pins[anchor]) {
            ++requiredSlots[*pin];
        }
        for (size_t bucket = 0; bucket < layout.Buckets.size(); ++bucket) {
            const auto& from = layout.Buckets[bucket];
            const auto& to = required.Buckets[bucket];
            if (from.has_value() != to.has_value()) {
                return false;
            }
            if (from) {
                const auto node = from->first;
                if (node != to->first || shardOrdinals[scan][bucket] % requiredSlots.at(node) != to->second) {
                    return false;
                }
                ++shardCounts[node];
            }
        }
        for (const auto& [node, count] : requiredSlots) {
            if (count < currentSlots[node] || count > shardCounts[node]) {
                return false;
            }
        }
        if (!apply) {
            return true;
        }

        for (const auto& [node, count] : requiredSlots) {
            for (size_t i = currentSlots[node]; i < count; ++i) {
                auto& task = graph.AddTask(*Drafts[scan].Info, TTask::UNKNOWN);
                Drafts[scan].Tasks.emplace_back(task.Id, node);
                pins[scan].emplace_back(node);
            }
        }
        std::ranges::sort(pins[scan]);
        scans[scan] = required;
        return true;
    };

    const auto tryAlignScanAcrossNodes = [&](TStageIdx stage, TStageIdx scan, TStageIdx anchor, const TConnection& edge) {
        if (!scans[scan] || !scans[anchor] || Drafts[scan].Type != FIXED || Drafts[anchor].Type != FIXED ||
            Drafts[scan].Tasks.empty() || Drafts[anchor].Tasks.empty() ||
            outputUses[scan].size() != 1 || outputUses[scan].begin()->second != 1 ||
            transformGroups[transformRoots[scan]].size() != 1) {
            return false;
        }
        const auto& from = *scans[scan];
        const auto& to = *scans[anchor];
        const auto& map = edge.GetMap();
        if (from.Buckets.size() != to.Buckets.size() || from.KeyTypes != to.KeyTypes ||
            static_cast<size_t>(map.RepartitionKeyColumnsSize()) != from.KeyTypes.size() ||
            !std::ranges::equal(map.GetRepartitionKeyColumnTypes(), from.KeyTypes)) {
            return false;
        }
        for (size_t bucket = 0; bucket < from.Buckets.size(); ++bucket) {
            if (from.Buckets[bucket].has_value() != to.Buckets[bucket].has_value()) {
                return false;
            }
        }

        auto& draft = Drafts[scan];
        const auto limit = draft.Info->Meta.Tx.Body->GetMaxTasksPerStage();
        const auto& shards = draft.Info->Meta.ColumnTableInfoPtr->Description.GetSharding().GetColumnShards();
        const auto& requiredPins = pins[anchor];
        THashMap<ui64, TStageInfoMeta::TScanTaskSlot> shardSlots;
        if (EnableRemoteColumnShardReadsForMap && draft.Tasks.size() <= requiredPins.size() &&
            (!limit || requiredPins.size() <= limit)) {
            for (size_t bucket = 0; bucket < to.Buckets.size(); ++bucket) {
                if (to.Buckets[bucket]) {
                    const auto [node, slot] = *to.Buckets[bucket];
                    shardSlots.emplace(shards.Get(bucket), TStageInfoMeta::TScanTaskSlot{node, slot});
                }
            }
            for (size_t i = 0; i < requiredPins.size(); ++i) {
                if (i < draft.Tasks.size()) {
                    draft.Tasks[i].second = requiredPins[i];
                } else {
                    const auto& task = graph.AddTask(*draft.Info, TTask::UNKNOWN);
                    draft.Tasks.emplace_back(task.Id, requiredPins[i]);
                }
            }
            pins[scan] = requiredPins;
            scans[scan] = to;
            draft.Info->Meta.ScanTaskSlotsByShard = std::move(shardSlots);
            return true;
        }

        // Split each existing scan task only when its shards go to different join tasks.
        // Each resulting read stays on its original shard node and sends a single stream.
        using TTaskPair = std::tuple<size_t, TNodeId, size_t>;
        TMap<TNodeId, TMap<TTaskPair, size_t>> slots;
        THashMap<ui64, size_t> channelsByTargetNode;
        for (size_t bucket = 0; bucket < from.Buckets.size(); ++bucket) {
            if (!from.Buckets[bucket]) {
                continue;
            }
            const auto [node, slot] = *from.Buckets[bucket];
            const auto [targetNode, targetSlot] = *to.Buckets[bucket];
            auto& nodeSlots = slots[node];
            const auto [it, inserted] = nodeSlots.emplace(TTaskPair{slot, targetNode, targetSlot}, nodeSlots.size());
            shardSlots.emplace(shards.Get(bucket), TStageInfoMeta::TScanTaskSlot{node, it->second});
            if (inserted) {
                ++channelsByTargetNode[targetNode];
            }
        }
        size_t count = 0;
        for (const auto& [node, channels] : channelsByTargetNode) {
            count += channels;
        }
        if (limit && count > limit) {
            return false;
        }

        THashMap<TNodeId, size_t> currentSlots;
        for (const auto& pin : pins[scan]) {
            ++currentSlots[*pin];
        }
        for (const auto& [node, nodeSlots] : slots) {
            for (size_t i = currentSlots.at(node); i < nodeSlots.size(); ++i) {
                auto& task = graph.AddTask(*draft.Info, TTask::UNKNOWN);
                draft.Tasks.emplace_back(task.Id, node);
            }
        }
        draft.Info->Meta.ScanTaskSlotsByShard = std::move(shardSlots);
        Drafts[stage].Info->Meta.PartitionMappedInputs.emplace(edge.GetInputIndex(), std::move(channelsByTargetNode));
        return true;
    };

    struct TTarget {
        size_t Count = 0;
        std::optional<TStageIdx> Anchor;
        std::optional<TStageIdx> Placement;
        TShuffle::HashKindCase Hash = TShuffle::kHashV1;
    };
    std::vector<std::optional<TTarget>> targets(stageCount);
    const auto canResize = [&](TStageIdx stage, size_t count) {
        return std::ranges::all_of(transformGroups[transformRoots[stage]], [&](TStageIdx member) {
            if (externalCapacity[member]) {
                return count <= *externalCapacity[member] && (count || !*externalCapacity[member]);
            }
            return !fixed[member] || Drafts[member].Tasks.size() == count;
        });
    };
    const auto mapInput = [&](TStageIdx stage, const TConnection& edge) {
        const auto& meta = Drafts[stage].Info->Meta;
        return edge.HasMap() && !meta.RepartitionedInputs.contains(edge.GetInputIndex()) &&
            !meta.PartitionMappedInputs.contains(edge.GetInputIndex());
    };
    const auto compatibleTargets = [&](const TTarget& left, const TTarget& right) {
        if (left.Count != right.Count || left.Hash != right.Hash) {
            return false;
        }
        if (left.Anchor && right.Anchor) {
            return *scans[*left.Anchor] == *scans[*right.Anchor];
        }
        if (left.Anchor || right.Anchor) {
            return false;
        }
        return left.Placement == right.Placement || (left.Placement && right.Placement &&
            pins[*left.Placement] == pins[*right.Placement]);
    };
    const auto pinConflicts = [&](TStageIdx stage, const TTarget& target) {
        if (pins[stage].empty() || !target.Placement) {
            return false;
        }
        const auto& actual = pins[stage];
        const auto& required = pins[*target.Placement];
        const bool resize = actual.size() != target.Count;
        if (resize && actual.front() != actual.back()) {
            return true;
        }
        for (size_t i = 0; i < required.size(); ++i) {
            const auto pin = actual[resize ? 0 : i];
            if (pin && required[i] && pin != required[i]) {
                return true;
            }
        }
        return false;
    };
    const auto placementConflicts = [&](TStageIdx stage, const TTarget& target) {
        return std::ranges::any_of(transformGroups[transformRoots[stage]], [&](TStageIdx member) {
            return pinConflicts(member, target);
        });
    };

    const auto hasRepartitionKeys = [](const TConnection& edge) {
        const auto& map = edge.GetMap();
        return map.RepartitionKeyColumnsSize() > 0 &&
            map.RepartitionKeyColumnsSize() == map.RepartitionKeyColumnTypesSize();
    };
    const auto isEmpty = [&](TStageIdx source) {
        return targets[source] ? !targets[source]->Count : Drafts[source].Tasks.empty() && !canResize(source, 1);
    };
    const auto canRepartition = [&](TStageIdx source, const TConnection& edge) {
        return edge.HasMap() && (isEmpty(source) ||
            (hasRepartitionKeys(edge) && outputUses[source].at(edge.GetOutputIndex()) == 1));
    };
    const auto setShuffle = [&](TStageIdx stage, const TConnection& edge, const TTarget& target) {
        const auto source = producer(stage, edge);
        const auto& from = Drafts[source];
        const bool empty = isEmpty(source);
        Y_ENSURE(empty || outputUses[source].at(edge.GetOutputIndex()) == 1,
            "Cannot repartition shared output " << edge.GetOutputIndex() << " of stage " << from.Info->Id.StageId
            << " into stage " << Drafts[stage].Info->Id.StageId);
        auto copy = edge;
        auto& shuffle = *copy.MutableHashShuffle();
        if (edge.HasMap()) {
            const auto& map = edge.GetMap();
            Y_ENSURE(empty || hasRepartitionKeys(edge),
                "Cannot repartition map input " << edge.GetInputIndex() << " from stage " << from.Info->Id.StageId
                << " into stage " << Drafts[stage].Info->Id.StageId << ": no verified repartition keys");
            *shuffle.MutableKeyColumns() = map.GetRepartitionKeyColumns();
            if (target.Anchor) {
                *shuffle.MutableColumnShardHashV1()->MutableKeyColumnTypes() = map.GetRepartitionKeyColumnTypes();
            }
            shuffle.SetUseSpilling(true);
        }
        if (target.Anchor) {
            const auto& expected = scans[*target.Anchor]->KeyTypes;
            const auto& keyTypes = shuffle.GetColumnShardHashV1().GetKeyColumnTypes();
            Y_ENSURE((empty && edge.HasMap()) || std::ranges::equal(keyTypes, expected),
                "Cannot align shuffle from stage " << from.Info->Id.StageId << " into stage "
                << Drafts[stage].Info->Id.StageId << ": incompatible ColumnShard partition keys");
        } else if (target.Hash == TShuffle::kHashV2) {
            shuffle.MutableHashV2();
        } else {
            shuffle.MutableHashV1();
        }
        Drafts[stage].Info->Meta.RepartitionedInputs.insert_or_assign(edge.GetInputIndex(), std::move(copy));
    };

    struct TScanMap {
        TStageIdx Stage;
        TStageIdx Source;
        TStageIdx Anchor;
        const TConnection* Edge;
    };
    std::vector<TScanMap> scanMaps;
    std::vector<std::vector<TStageIdx>> mapConsumers(stageCount);
    std::vector<size_t> mapInputs(stageCount);
    // Trace the layout through the original maps. The added scan maps are resolved below.
    for (TStageIdx stage = 0; stage < stageCount; ++stage) {
        for (const auto& edge : physicalStage(stage).GetInputs()) {
            if (isLookupMap(edge) || (edge.HasMap() && !edge.GetMap().GetAlignScanToExistingMap())) {
                mapConsumers[producer(stage, edge)].push_back(stage);
                ++mapInputs[stage];
            }
            if (!edge.HasMap() || !edge.GetMap().GetAlignScanToExistingMap()) {
                continue;
            }
            auto anchor = stage;
            while (!scans[anchor]) {
                std::optional<TStageIdx> upstream;
                for (const auto& input : physicalStage(anchor).GetInputs()) {
                    if (input.HasMap() && !input.GetMap().GetAlignScanToExistingMap()) {
                        if (upstream) {
                            upstream.reset();
                            break;
                        }
                        upstream = producer(anchor, input);
                    }
                }
                if (!upstream) {
                    break;
                }
                anchor = *upstream;
            }

            scanMaps.push_back({stage, producer(stage, edge), anchor, &edge});
        }
    }

    const auto canGrowMapChain = [&](TStageIdx anchor, TStageIdx targetScan) {
        const TTarget target{.Count = Drafts[targetScan].Tasks.size(), .Placement = targetScan};
        std::vector<TStageIdx> pending = mapConsumers[anchor];
        while (!pending.empty()) {
            const auto current = pending.back();
            pending.pop_back();
            const auto limit = Drafts[current].Info->Meta.Tx.Body->GetMaxTasksPerStage();
            if (mapInputs[current] != 1 || transformGroups[transformRoots[current]].size() != 1 ||
                !canResize(current, target.Count) || placementConflicts(current, target) || (limit && target.Count > limit)) {
                return false;
            }
            pending.insert(pending.end(), mapConsumers[current].begin(), mapConsumers[current].end());
        }
        return true;
    };

    // Try the largest starting layout first so subsequent scans can grow to match
    // it without changing a layout that has already accepted another input.
    std::ranges::stable_sort(scanMaps, std::ranges::greater{}, [&](const auto& map) {
        return Drafts[map.Source].Tasks.size();
    });
    std::vector<TScanMap> unmatchedScanMaps;
    for (const auto& scanMap : scanMaps) {
        const auto& [stage, source, anchor, edge] = scanMap;
        if (scans[anchor]) {
            const auto anchorCount = Drafts[anchor].Tasks.size();
            const auto sourceCount = Drafts[source].Tasks.size();
            if (sourceCount <= anchorCount) {
                if (canResize(stage, anchorCount) && tryAlignScan(source, anchor)) {
                    continue;
                }
            } else if (scans[source] && canGrowMapChain(anchor, source) && tryAlignScan(anchor, source)) {
                continue;
            }
        }
        unmatchedScanMaps.push_back(scanMap);
    }
    // Local alignment can grow the anchor. Build cross-node routes against its final layout.
    for (const auto& [stage, source, anchor, edge] : unmatchedScanMaps) {
        if (scans[anchor] && canResize(stage, Drafts[anchor].Tasks.size()) && tryAlignScanAcrossNodes(stage, source, anchor, *edge)) {
            continue;
        }
        auto fallback = *edge;
        auto& shuffle = *fallback.MutableHashShuffle();
        const auto& map = edge->GetMap();
        *shuffle.MutableKeyColumns() = map.GetRepartitionKeyColumns();
        *shuffle.MutableColumnShardHashV1()->MutableKeyColumnTypes() = map.GetRepartitionKeyColumnTypes();
        shuffle.SetUseSpilling(true);
        Drafts[stage].Info->Meta.RepartitionedInputs.emplace(edge->GetInputIndex(), std::move(fallback));
    }

    // Resolve downstream consumers first. A shared producer retains the first layout
    // assigned to it, and an incompatible use gets its own shuffle.
    for (TStageIdx stage = stageCount; stage-- > 0;) {
        const auto& inputs = physicalStage(stage).GetInputs();
        if (targets[stage] || std::ranges::count_if(inputs, [&](const auto& edge) { return mapInput(stage, edge) || isLookupMap(edge); }) < 2) {
            continue;
        }

        TTarget target;
        std::optional<TShuffle::HashKindCase> frontierHash;
        std::vector<bool> visited(stageCount);
        std::vector<TStageIdx> pending{stage};
        while (!pending.empty()) {
            const auto current = pending.back();
            pending.pop_back();
            if (visited[current]) {
                continue;
            }
            visited[current] = true;
            const auto count = Drafts[current].Tasks.size();
            if (current != stage) {
                target.Count = std::max(target.Count, count);
            }
            if (scans[current] && count && (!target.Anchor ||
                count > Drafts[*target.Anchor].Tasks.size() ||
                (count == Drafts[*target.Anchor].Tasks.size() && current < *target.Anchor))) {
                target.Anchor = current;
            }
            if (const auto source = transformSources[current]; source && !targets[*source]) {
                pending.push_back(*source);
            }
            for (const auto& edge : physicalStage(current).GetInputs()) {
                if (mapInput(current, edge) || isLookupMap(edge)) {
                    pending.push_back(producer(current, edge));
                } else if (edge.HasHashShuffle() && !frontierHash) {
                    frontierHash = edge.GetHashShuffle().GetHashKindCase();
                }
            }
        }
        if (target.Anchor) {
            target.Count = Drafts[*target.Anchor].Tasks.size();
            target.Placement = target.Anchor;
            target.Hash = TShuffle::kColumnShardHashV1;
        } else if (frontierHash == TShuffle::kHashV2) {
            target.Hash = TShuffle::kHashV2;
        }
        if (!target.Placement) {
            for (TStageIdx candidate = 0; candidate <= stage; ++candidate) {
                if (visited[candidate]) {
                    for (const auto member : transformGroups[transformRoots[candidate]]) {
                        if (!pins[member].empty() && pins[member].size() == target.Count) {
                            target.Placement = member;
                            break;
                        }
                    }
                    if (target.Placement) {
                        break;
                    }
                }
            }
        }
        Y_ENSURE(canResize(stage, target.Count), "Cannot align map inputs of fixed stage " << Drafts[stage].Info->Id.StageId);
        Y_ENSURE(!placementConflicts(stage, target), "Cannot align pinned map consumer stage " << Drafts[stage].Info->Id.StageId);

        const auto incompatible = [&](TStageIdx source, bool apply) {
            const auto& members = transformGroups[transformRoots[source]];
            for (const auto member : members) {
                if (targets[member]) {
                    if (!compatibleTargets(*targets[member], target)) {
                        return true;
                    }
                } else if (target.Count && columnReads[member]) {
                    if (!target.Anchor || !tryAlignScan(member, *target.Anchor, apply)) {
                        return true;
                    }
                    // A scan can grow only in a singleton group. Its new count and
                    // pins will match the anchor even during a read-only check.
                    if (!apply && Drafts[member].Tasks.size() != target.Count) {
                        return false;
                    }
                }
            }
            return !canResize(source, target.Count) || placementConflicts(source, target);
        };

        // A broadcast probe or an aggregate can have an unkeyed Map. Propagate
        // constraints in producer order before committing any placement, stopping
        // at the first Map that can repartition the branch on verified keys.
        std::vector<bool> blocked(stageCount);
        for (TStageIdx current = 0; current < stage; ++current) {
            if (!visited[current] || targets[current]) {
                continue;
            }
            if (const auto source = transformSources[current]; source && blocked[*source]) {
                blocked[current] = true;
                continue;
            }
            for (const auto& edge : physicalStage(current).GetInputs()) {
                if (!mapInput(current, edge) && !isLookupMap(edge)) {
                    continue;
                }
                const auto source = producer(current, edge);
                if (!canRepartition(source, edge) && (blocked[source] || incompatible(source, /*apply=*/false))) {
                    blocked[current] = true;
                    break;
                }
            }
        }

        std::fill(visited.begin(), visited.end(), false);
        pending.push_back(stage);
        while (!pending.empty()) {
            const auto current = pending.back();
            pending.pop_back();
            if (visited[current]) {
                continue;
            }
            visited[current] = true;
            targets[current] = target;
            auto& meta = Drafts[current].Info->Meta;
            if (target.Anchor) {
                meta.MapAlignmentAnchor = Drafts[*target.Anchor].Info->Id;
            }
            if (const auto source = transformSources[current]; source && !targets[*source]) {
                pending.push_back(*source);
            }

            for (const auto& edge : physicalStage(current).GetInputs()) {
                const auto source = producer(current, edge);
                if (mapInput(current, edge) || isLookupMap(edge)) {
                    if (blocked[source] && canRepartition(source, edge)) {
                        setShuffle(current, edge, target);
                    } else if (incompatible(source, /*apply=*/true)) {
                        Y_ENSURE(edge.HasMap(), "Cannot repartition stream lookup input of stage " << Drafts[current].Info->Id.StageId);
                        if (!target.Anchor || targets[source] || !tryAlignScanAcrossNodes(current, source, *target.Anchor, edge)) {
                            setShuffle(current, edge, target);
                        } else if (mapInput(current, edge)) {
                            pending.push_back(source);
                        }
                    } else if (!targets[source]) {
                        pending.push_back(source);
                    }
                } else if (edge.HasHashShuffle() && edge.GetHashShuffle().GetHashKindCase() != target.Hash) {
                    // Without optimizer-provided ColumnShard keys the hash frontier cannot
                    // be redirected into a table layout safely.
                    setShuffle(current, edge, target);
                }
            }
        }
    }

    // A generic shuffle can replace a map that the compiler treated as ColumnShard
    // partitioned. Carry the new hash forward through retained maps, and align
    // sibling shuffles even at stages with just one map input.
    std::vector<std::optional<TShuffle::HashKindCase>> changedHashes(stageCount);
    for (TStageIdx stage = 0; stage < stageCount; ++stage) {
        const auto& meta = Drafts[stage].Info->Meta;
        if (columnReads[stage] || meta.IsCsWriteAffinitySink()) {
            continue;
        }

        auto& changedHash = changedHashes[stage];
        const auto inheritHash = [&](std::optional<TShuffle::HashKindCase> hash) {
            if (hash) {
                Y_ENSURE(!changedHash || changedHash == hash,
                    "Incompatible map hash functions at stage " << Drafts[stage].Info->Id.StageId);
                changedHash = hash;
            }
        };
        const auto& inputs = physicalStage(stage).GetInputs();
        for (const auto& edge : inputs) {
            const auto source = producer(stage, edge);
            if (mapInput(stage, edge) || isLookupMap(edge)) {
                inheritHash(changedHashes[source]);
                continue;
            }
            const auto it = meta.RepartitionedInputs.find(edge.GetInputIndex());
            const auto sourceCount = targets[source] ? targets[source]->Count : Drafts[source].Tasks.size();
            if (it != meta.RepartitionedInputs.end() && sourceCount) {
                const auto hash = it->second.GetHashShuffle().GetHashKindCase();
                if (hash == TShuffle::kHashV1 || hash == TShuffle::kHashV2) {
                    inheritHash(hash);
                }
            }
        }
        if (!changedHash) {
            continue;
        }
        Y_ENSURE(!targets[stage] || targets[stage]->Hash == *changedHash,
            "Incompatible resolved partitioning at stage " << Drafts[stage].Info->Id.StageId);
        for (const auto& edge : inputs) {
            const auto it = meta.RepartitionedInputs.find(edge.GetInputIndex());
            const auto& effective = it == meta.RepartitionedInputs.end() ? edge : it->second;
            if (effective.HasHashShuffle() && effective.GetHashShuffle().GetHashKindCase() != *changedHash) {
                setShuffle(stage, effective, TTarget{.Hash = *changedHash});
            }
        }
    }

    std::vector<TStageIdx> parent(stageCount);
    std::iota(parent.begin(), parent.end(), 0);
    const auto rootOf = [&](TStageIdx stage) {
        while (parent[stage] != stage) {
            parent[stage] = parent[parent[stage]];
            stage = parent[stage];
        }
        return stage;
    };
    const auto merge = [&](TStageIdx left, TStageIdx right) {
        left = rootOf(left);
        right = rootOf(right);
        parent[std::max(left, right)] = std::min(left, right);
    };
    for (TStageIdx stage = 0; stage < stageCount; ++stage) {
        for (const auto& edge : physicalStage(stage).GetInputs()) {
            if (mapInput(stage, edge) || isLookupMap(edge)) {
                merge(stage, producer(stage, edge));
            }
        }
        if (const auto source = transformSources[stage]) {
            merge(stage, *source);
        }
    }

    struct TPlacementGroup {
        std::optional<size_t> Count;
        bool Fixed = false;
        bool Aligned = false;
        bool HasHardConstraint = false;
    };
    std::vector<TPlacementGroup> groups(stageCount);
    for (TStageIdx stage = 0; stage < stageCount; ++stage) {
        auto& group = groups[rootOf(stage)];
        if (targets[stage] || fixed[stage]) {
            const auto count = targets[stage] ? targets[stage]->Count : Drafts[stage].Tasks.size();
            Y_ENSURE(!group.Count || *group.Count == count, "Incompatible map task counts at stage " << Drafts[stage].Info->Id.StageId);
            group.Count = count;
        }
        group.Fixed |= Drafts[stage].Type == FIXED;
        group.Aligned |= targets[stage].has_value();
        group.HasHardConstraint |= fixed[stage];
    }

    DeferGroups = false;
    ResolvedMapInputs = true;
    for (TStageIdx stage = 0; stage < stageCount; ++stage) {
        auto& draft = Drafts[stage];
        const auto root = rootOf(stage);
        const auto& group = groups[root];
        const auto count = group.Count.value_or(Drafts[root].Tasks.size());
        Y_ENSURE(canResize(stage, count), "Cannot resize fixed stage " << draft.Info->Id.StageId);

        // Align slot order across independently counted branches before adding their pins.
        if (group.Aligned && !pins[stage].empty()) {
            std::ranges::stable_sort(draft.Tasks, {}, [](const auto& task) { return task.second; });
        }
        const auto node = draft.Tasks.empty() ? std::nullopt : draft.Tasks.front().second;
        if (draft.Tasks.size() > count) {
            draft.Tasks.resize(count);
        }
        while (draft.Tasks.size() < count) {
            auto& task = graph.AddTask(*draft.Info, TTask::UNKNOWN);
            draft.Tasks.emplace_back(task.Id, node);
        }

        if (root == stage) {
            const bool fixedCount = group.Fixed || (group.Aligned && group.HasHardConstraint);
            AddStage(*draft.Info, fixedCount ? FIXED : ANY, draft.Inputs);
        } else {
            AddStage(*draft.Info, COPY, draft.Inputs, Drafts[root].Info->Id);
        }
        for (const auto& [id, pin] : draft.Tasks) {
            AddTask(graph.GetTask(id), pin);
        }
    }

    Drafts.clear();
    DraftIds.clear();
}

// static
void TMaxTasksGraph::PlaceColumnOnNode(TGroup& group, size_t columnIdx, TNodeIdx node) {
    group.ColumnNodes.at(columnIdx) = node;
}

void TMaxTasksGraph::EstimateTasksResources() {
    size_t totalTasks = 0;
    for (const auto& stage : Stages) {
        totalTasks += stage.Tasks.size();
    }

    for (auto& group : Groups) {
        TColumnCost cost;
        for (TStageIdx stageIdx : group.Stages) {
            const auto& stage = Stages[stageIdx];
            if (stage.Tasks.empty()) {
                continue; // empty stage (e.g. a COPY of an empty input) contributes no task to the column.
            }

            TTaskResourceEstimation est;
            est.ChannelBuffersCount = (stage.Info->InputsCount ? 1 : 0) + (stage.Info->OutputsCount ? 1 : 0);
            est.HeavyProgram = stage.Info->Meta.GetStage(stage.Info->Id).GetProgram().GetSettings().GetHasMapJoin();
            EstimateTaskResources(est, EstimationParams, totalTasks);

            cost.Memory += est.TotalMemoryLimit;
            cost.Tasks += 1; // one task of this stage per column.
        }
        group.ColumnCost = cost;
    }
}

std::optional<TMaxTasksGraph::TNodeIdx> TMaxTasksGraph::LocalNodeIdx(const TPlacementParams& params) const {
    if (params.ExecuterNodeId == 0) {
        return std::nullopt;
    }
    auto it = NodeIds.find(params.ExecuterNodeId);
    if (it == NodeIds.end()) {
        return std::nullopt;
    }
    return it->second;
}

void TMaxTasksGraph::DistributeTasksToNodes(const TPlacementParams& params) {
    if (NodesCount() == 0) {
        return;
    }

    const std::optional<TNodeIdx> executer = LocalNodeIdx(params);
    if (executer) {
        if (TryPlaceAllLocally(params, *executer)) {
            CheckInvariants();
            return;
        }
        PinTopStageLocally(params, *executer);
    }

    // Resource-aware placement first - and round-robin only when it can't fit everything.
    // Pinned columns are kept by both paths (idempotent).
    if (!DistributeByResources(params, executer)) {
        DistributeRoundRobin();
    }

    CheckInvariants();
}

bool TMaxTasksGraph::TryPlaceAllLocally(const TPlacementParams& params, TNodeIdx executer) {
    ui64 totalMemory = 0;
    ui64 totalTasks = 0;
    size_t freeColumns = 0;
    std::set<TNodeIdx> pinnedNodes;
    for (const auto& group : Groups) {
        totalMemory += group.ColumnCost.Memory * group.ColumnNodes.size();
        totalTasks += static_cast<ui64>(group.ColumnCost.Tasks) * group.ColumnNodes.size();
        for (const auto& node : group.ColumnNodes) {
            if (node) {
                pinnedNodes.insert(*node);
            } else {
                ++freeColumns;
            }
        }
    }

    if (freeColumns == 0) {
        return false; // nothing left to place locally; keep the already-pinned columns.
    }

    constexpr ui64 memoryOverflow = 2;
    const ui64 nonParallelLimit = params.MayRunTasksLocally
        ? params.MaxNonParallelDataQueryTasksLimit
        : params.MaxNonParallelTasksExecutionLimit;

    const bool singleNodeMakesSense = (totalTasks <= nonParallelLimit) || (pinnedNodes.size() == 1);
    const bool fitsLocally = totalMemory * memoryOverflow <= params.LocalMemory
        && totalTasks <= params.LocalExecutionUnits;

    if (!fitsLocally || !singleNodeMakesSense) {
        return false;
    }

    for (auto& group : Groups) {
        for (auto& node : group.ColumnNodes) {
            if (!node) {
                node = executer;
            }
        }
    }
    return true;
}

void TMaxTasksGraph::PinTopStageLocally(const TPlacementParams& params, TNodeIdx executer) {
    const auto stageLevel = [](const TStage& stage) {
        return stage.Info->Meta.GetStage(stage.Info->Id).GetProgram().GetSettings().GetStageLevel();
    };

    std::optional<ui64> maxLevel;
    for (const auto& stage : Stages) {
        if (stage.Tasks.empty()) {
            continue;
        }
        const ui64 level = stageLevel(stage);
        if (!maxLevel || level > *maxLevel) {
            maxLevel = level;
        }
    }
    if (!maxLevel) {
        return;
    }

    ui64 topTasks = 0;
    for (const auto& stage : Stages) {
        if (!stage.Tasks.empty() && stageLevel(stage) == *maxLevel) {
            topTasks += stage.Tasks.size();
        }
    }

    // More than the limit -> the top stage is parallel (not a merge/union-all collector); leave it to the spread.
    if (topTasks > params.MaxNonParallelTopStageExecutionLimit) {
        return;
    }

    // The collector pin is optional. Account for mandatory pins before using the local budget.
    auto budget = NodeResources[executer];
    for (const auto& group : Groups) {
        const ui64 memory = PlacementMemoryCost(group.ColumnCost.Memory);
        for (const auto& node : group.ColumnNodes) {
            if (node == executer) {
                budget.RemainsMemory -= std::min(budget.RemainsMemory, memory);
                budget.RemainsTasks -= std::min(budget.RemainsTasks, group.ColumnCost.Tasks);
            }
        }
    }

    for (const auto& stage : Stages) {
        if (stage.Tasks.empty() || stageLevel(stage) != *maxLevel) {
            continue;
        }
        auto& group = Groups[stage.Group];
        const ui64 memory = PlacementMemoryCost(group.ColumnCost.Memory);
        for (size_t columnIdx = 0; columnIdx < stage.Tasks.size(); ++columnIdx) {
            if (!group.ColumnNodes[columnIdx] &&
                memory <= budget.RemainsMemory && group.ColumnCost.Tasks <= budget.RemainsTasks)
            {
                group.ColumnNodes[columnIdx] = executer;
                budget.RemainsMemory -= memory;
                budget.RemainsTasks -= group.ColumnCost.Tasks;
            }
        }
    }
}

bool TMaxTasksGraph::DistributeByResources(const TPlacementParams& params, std::optional<TNodeIdx> executer) {
    if (params.PreferLocalDatacenterExecution && executer) {
        const TString& localDc = NodeResources[*executer].DataCenterId;
        std::vector<bool> localDcNodes(NodesCount(), false);
        size_t localCount = 0;
        for (TNodeIdx n = 0; n < NodesCount(); ++n) {
            if (NodeResources[n].DataCenterId == localDc) {
                localDcNodes[n] = true;
                ++localCount;
            }
        }
        if (localCount > 0 && localCount < NodesCount() && DistributeByResourcesOnNodes(localDcNodes)) {
            return true;
        }
    }

    return DistributeByResourcesOnNodes(std::vector<bool>(NodesCount(), true));
}

bool TMaxTasksGraph::DistributeByResourcesOnNodes(const std::vector<bool>& allowedNodes) {
    // Working per-node budget, started from the snapshot and pre-charged with the already-pinned columns. Pinned columns
    // charge their own node even if it is outside allowedNodes (their placement is fixed).
    std::vector<ui64> freeMemory(NodesCount());
    std::vector<ui32> freeTasks(NodesCount());
    std::vector<size_t> tasksOnNode(NodesCount(), 0); // load metric for the spread tie-break.
    for (TNodeIdx n = 0; n < NodesCount(); ++n) {
        freeMemory[n] = NodeResources[n].RemainsMemory;
        freeTasks[n] = NodeResources[n].RemainsTasks;
    }

    std::vector<std::pair<TGroupIdx, size_t>> freeColumns; // (group, column index) of every column still to place.
    for (TGroupIdx g = 0; g < Groups.size(); ++g) {
        const auto& group = Groups[g];
        for (size_t columnIdx = 0; columnIdx < group.ColumnNodes.size(); ++columnIdx) {
            if (const auto& node = group.ColumnNodes[columnIdx]) {
                const TNodeIdx n = *node;
                freeMemory[n] -= std::min(freeMemory[n], PlacementMemoryCost(group.ColumnCost.Memory));
                freeTasks[n] -= std::min<ui32>(freeTasks[n], group.ColumnCost.Tasks);
                tasksOnNode[n] += group.ColumnCost.Tasks;
            } else {
                freeColumns.emplace_back(g, columnIdx);
            }
        }
    }

    // Place the heaviest columns first: harder-to-fit columns get the pick of the nodes (mirrors KqpPlanner). Stable, so
    // equal-cost columns keep creation (group) order and stay contiguous per group - otherwise a small group's columns
    // could interleave into a large sibling and perturb its otherwise-even spread.
    std::ranges::stable_sort(freeColumns, [&](const auto& lhs, const auto& rhs) {
        return Groups[lhs.first].ColumnCost.Memory > Groups[rhs.first].ColumnCost.Memory;
    });

    std::vector<TNodeIdx> placement(freeColumns.size()); // chosen node per free column; applied only if all fit.
    for (size_t i = 0; i < freeColumns.size(); ++i) {
        const auto& group = Groups[freeColumns[i].first];
        const ui64 memNeed = PlacementMemoryCost(group.ColumnCost.Memory);
        const ui32 taskNeed = group.ColumnCost.Tasks;

        // A real column always holds at least one task; zero means EstimateTasksResources hasn't run (e.g. unit tests),
        // so there is no resource signal to place by - fall back to round-robin.
        if (taskNeed == 0) {
            return false;
        }

        // Least-loaded fitting node among the allowed ones, tie-broken by most free memory, then most free task slots.
        std::optional<TNodeIdx> best;
        for (TNodeIdx n = 0; n < NodesCount(); ++n) {
            if (!allowedNodes[n] || freeMemory[n] < memNeed || freeTasks[n] < taskNeed) {
                continue;
            }
            if (!best) {
                best = n;
            } else if (tasksOnNode[n] != tasksOnNode[*best]) {
                if (tasksOnNode[n] < tasksOnNode[*best]) { best = n; }
            } else if (freeMemory[n] != freeMemory[*best]) {
                if (freeMemory[n] > freeMemory[*best]) { best = n; }
            } else if (freeTasks[n] > freeTasks[*best]) {
                best = n;
            }
        }

        if (!best) {
            return false; // doesn't fit anywhere - return without touching the placement.
        }

        placement[i] = *best;
        freeMemory[*best] -= memNeed;
        freeTasks[*best] -= taskNeed;
        tasksOnNode[*best] += taskNeed;
    }

    for (size_t i = 0; i < freeColumns.size(); ++i) {
        PlaceColumnOnNode(Groups[freeColumns[i].first], freeColumns[i].second, placement[i]);
    }
    return true;
}

void TMaxTasksGraph::DistributeRoundRobin() {
    // Place every free column round-robin. Pinned columns already have a node and are left untouched (idempotent).
    for (auto& group : Groups) {
        TNodeIdx roundRobin = 0;
        for (size_t columnIdx = 0; columnIdx < group.ColumnNodes.size(); ++columnIdx) {
            if (!group.ColumnNodes[columnIdx]) {
                PlaceColumnOnNode(group, columnIdx, roundRobin);
                if (++roundRobin == NodesCount()) {
                    roundRobin = 0;
                }
            }
        }
    }
}

std::vector<TMaxTasksGraph::TColumnsPerNode> TMaxTasksGraph::GroupColumns() const {
    std::vector<TColumnsPerNode> result(Groups.size(), TColumnsPerNode(NodesCount(), 0));
    for (TGroupIdx g = 0; g < Groups.size(); ++g) {
        for (const auto& columnNode : Groups[g].ColumnNodes) {
            Y_ENSURE(columnNode.has_value(), "Shrink before all columns are placed (call DistributeTasksToNodes first)");
            result[g][*columnNode]++;
        }
    }
    return result;
}

void TMaxTasksGraph::Shrink() {
    if (Stages.empty() || NodesCount() == 0) {
        return;
    }

    // TODO: verify that there are no empty stages.

    const auto base = GroupColumns();

    std::vector<size_t> columnsPerNode(NodesCount(), 0);
    for (const auto& groupColumns : base) {
        for (TNodeIdx n = 0; n < NodesCount(); ++n) {
            columnsPerNode[n] += groupColumns[n];
        }
    }

    double lo = 0.0;
    double hi = 1.0;

    if (IsFeasible(base, hi) || !IsFeasible(base, lo)) {
        return;
    }

    // Binary search the global scale coefficient.
    const int maxIterations = 50;
    const double epsilon = 1 / double(*std::ranges::max_element(columnsPerNode));

    for (int i = 0; i < maxIterations && (hi - lo > epsilon); ++i) {
        double mid = (lo + hi) / 2.0;
        if (IsFeasible(base, mid)) {
            lo = mid;
        } else {
            hi = mid;
        }
    }

    // Apply the last feasible distribution: per group, keep the first LastFeasible[g][n] columns on each node (in
    // creation order) and drop the rest - removing a column drops its task from every member stage at once.
    for (TGroupIdx g = 0; g < Groups.size(); ++g) {
        auto& group = Groups[g];
        const auto& target = LastFeasible[g];

        std::vector<size_t> kept(NodesCount(), 0);
        std::vector<bool> survives(group.ColumnNodes.size(), false);
        for (size_t columnIdx = 0; columnIdx < group.ColumnNodes.size(); ++columnIdx) {
            const TNodeIdx n = *group.ColumnNodes[columnIdx];
            if (kept[n] < target[n]) {
                survives[columnIdx] = true;
                kept[n]++;
            }
        }

        std::vector<std::optional<TNodeIdx>> survivingColumns;
        for (size_t columnIdx = 0; columnIdx < survives.size(); ++columnIdx) {
            if (survives[columnIdx]) {
                survivingColumns.push_back(group.ColumnNodes[columnIdx]);
            }
        }
        group.ColumnNodes = std::move(survivingColumns);

        for (TStageIdx stageIdx : group.Stages) {
            auto& tasks = Stages[stageIdx].Tasks;
            std::vector<ui64> survivingTasks;
            for (size_t columnIdx = 0; columnIdx < survives.size(); ++columnIdx) {
                if (survives[columnIdx]) {
                    survivingTasks.push_back(tasks[columnIdx]);
                }
            }
            tasks = std::move(survivingTasks);
        }
    }
}

void TMaxTasksGraph::PlaceTasks(TKqpTasksGraph& graph) {
    auto& tasks = graph.GetTasks();

    // Mark survivors: every task Id still referenced after Shrink.
    std::vector<bool> survives(tasks.size() + 1, false);
    for (const auto& stage : Stages) {
        for (ui64 id : stage.Tasks) {
            survives.at(id) = true;
        }
    }

    // Rebuild the graph's task list keeping survivors, renumbering them so Ids stay contiguous.
    TVector<TTask> compacted;
    std::vector<ui64> idMap(tasks.size() + 1, 0); // old Id -> new Id (0 = removed)
    for (auto& task : tasks) {
        const ui64 oldId = task.Id;
        if (survives[oldId]) {
            auto& kept = compacted.emplace_back(std::move(task));
            kept.Id = compacted.size();
            idMap[oldId] = kept.Id;
        }
    }
    tasks = std::move(compacted);

    // Lay the surviving tasks into stageInfo.Tasks (node-major order), remapping Ids and stamping ExpectedNodeId. Every
    // member stage of a group emits columns in the same order, so co-located tasks stay index-aligned across the group.
    for (auto& stage : Stages) {
        const auto& group = Groups[stage.Group];

        // A column may be left unplaced when the placement pipeline is disabled: its tasks are laid into
        // the stage in column (creation) order without an ExpectedNodeId, deferring the node choice to TKqpPlanner.
        std::vector<std::vector<ui64>> byNode(NodesCount());
        std::vector<ui64> unplaced;
        for (size_t columnIdx = 0; columnIdx < stage.Tasks.size(); ++columnIdx) {
            const ui64 id = idMap.at(stage.Tasks[columnIdx]);
            if (const auto& node = group.ColumnNodes[columnIdx]) {
                byNode[*node].push_back(id);
            } else {
                unplaced.push_back(id);
            }
        }

        auto& stageTasks = stage.Info->Tasks;
        stageTasks.clear();
        for (TNodeIdx n = 0; n < NodesCount(); ++n) {
            for (ui64 id : byNode[n]) {
                graph.GetTask(id).Meta.ExpectedNodeId = NodeIdByIdx[n];
                stageTasks.push_back(id);
            }
        }
        for (ui64 id : unplaced) {
            stageTasks.push_back(id); // no ExpectedNodeId - placed later by TKqpPlanner.
        }
    }

    // Check that tasks from one column are placed on the same node.
    for (const auto& group : Groups) {
        const auto& rootTasks = Stages[group.Root].Info->Tasks;
        for (TStageIdx memberIdx : group.Stages) {
            if (memberIdx == group.Root) {
                continue;
            }

            const auto& memberTasks = Stages[memberIdx].Info->Tasks;
            Y_ENSURE(memberTasks.size() == rootTasks.size(),
                "Copy-group placement mismatch: root stage[" << group.Root << "] has " << rootTasks.size()
                    << " tasks, but member stage[" << memberIdx << "] has " << memberTasks.size());

            for (size_t i = 0; i < memberTasks.size(); ++i) {
                const auto& rootNode = graph.GetTask(rootTasks[i]).Meta.ExpectedNodeId;
                const auto& memberNode = graph.GetTask(memberTasks[i]).Meta.ExpectedNodeId;
                if (!rootNode && !memberNode) {
                    continue; // unplaced column (ShrinkTasks off): node choice deferred to TKqpPlanner.
                }
                Y_ENSURE(rootNode && memberNode && *rootNode == *memberNode,
                    "Copy-group placement mismatch: root stage[" << group.Root << "] task[" << i << "] is on node "
                        << (rootNode ? ToString(*rootNode) : TString("<none>")) << ", but member stage[" << memberIdx
                        << "] task[" << i << "] (same column) is on node "
                        << (memberNode ? ToString(*memberNode) : TString("<none>")));
            }
        }
    }
}

size_t TMaxTasksGraph::GetStageTasksCount(const TStageId& stage, TNodeId node) const {
    const auto& group = Groups.at(Stages.at(StageIds.at(stage)).Group);
    const TNodeIdx nodeIdx = NodeIds.at(node);
    size_t count = 0;
    for (const auto& columnNode : group.ColumnNodes) {
        if (columnNode == nodeIdx) {
            count++;
        }
    }
    return count;
}

size_t TMaxTasksGraph::GetStageTasksCount(const TStageId& stage) const {
    if (DeferGroups) {
        return Drafts.at(DraftIds.at(stage)).Tasks.size();
    }
    return Stages.at(StageIds.at(stage)).Tasks.size();
}

bool TMaxTasksGraph::IsFeasible(const std::vector<TColumnsPerNode>& base, double alpha) const {
    auto columns = ComputeScaledColumns(base, alpha);

    for (TNodeIdx nodeIdx = 0; nodeIdx < NodesCount(); ++nodeIdx) {
        if (CountChannelsOnNode(columns, nodeIdx) > MaxChannelsCount) {
            return false;
        }
    }

    LastFeasible = std::move(columns);

    return true;
}

std::vector<TMaxTasksGraph::TColumnsPerNode> TMaxTasksGraph::ComputeScaledColumns(const std::vector<TColumnsPerNode>& base, double alpha) const {
    if (alpha == 1.0) {
        return base;
    }

    // Groups are independent placement units: a FIXED group keeps its columns, any other group is scaled by alpha.
    // (Copy stages don't need special handling here - they share their group's columns by construction.)
    std::vector<TColumnsPerNode> result(Groups.size());
    for (TGroupIdx g = 0; g < Groups.size(); ++g) {
        result[g] = Groups[g].Fixed ? base[g] : ScaleColumns(base[g], alpha);
    }
    return result;
}

TMaxTasksGraph::TColumnsPerNode TMaxTasksGraph::ScaleColumns(const TColumnsPerNode& origin, double alpha) const {
    const size_t nodeCount = origin.size();
    TColumnsPerNode result(nodeCount, 0);

    const size_t oldTotal = Total(origin);
    if (oldTotal == 0) {
        return result;
    }

    const size_t newTotal = std::max<size_t>(oldTotal * alpha, 1);

    std::vector<double> fractions(nodeCount);
    for (size_t j = 0; j < nodeCount; ++j) {
        double scaled = origin[j] * alpha;
        result[j] = scaled;
        fractions[j] = scaled - result[j];
    }

    size_t currentTotal = Total(result);
    size_t remainder = (newTotal > currentTotal) ? (newTotal - currentTotal) : 0;

    if (remainder > 0) {
        std::vector<size_t> indices(nodeCount);
        std::iota(indices.begin(), indices.end(), 0);
        std::partial_sort(
            indices.begin(),
            indices.begin() + std::min(remainder, nodeCount),
            indices.end(),
            [&](size_t a, size_t b) { return fractions[a] > fractions[b]; }
        );

        for (size_t k = 0; k < std::min(remainder, nodeCount); ++k) {
            result[indices[k]] += 1;
        }
    }

    if (currentTotal + remainder == 0) {
        size_t bestNode = std::distance(origin.begin(), std::max_element(origin.begin(), origin.end()));
        result[bestNode] = 1;
    }

    return result;
}

size_t TMaxTasksGraph::CountChannelsOnNode(const std::vector<TColumnsPerNode>& columns, TNodeIdx nodeIdx) const {
    std::vector<size_t> groupTotal(columns.size());
    for (TGroupIdx g = 0; g < columns.size(); ++g) {
        groupTotal[g] = Total(columns[g]);
    }

    ui64 totalChannels = 0;
    if (ResolvedMapInputs) {
        for (const auto& stage : Stages) {
            const auto& physical = stage.Info->Meta.GetStage(stage.Info->Id);
            auto inputStage = stage.Inputs.begin();
            for (const auto& input : physical.GetInputs()) {
                const auto inputGroup = Stages[*inputStage++].Group;
                if (const auto* targets = stage.Info->Meta.PartitionMappedInputs.FindPtr(input.GetInputIndex())) {
                    totalChannels += columns[inputGroup][nodeIdx];
                    if (const auto* count = targets->FindPtr(NodeIdByIdx[nodeIdx])) {
                        totalChannels += *count;
                    }
                    continue;
                }
                const bool shuffle = input.HasHashShuffle() || stage.Info->Meta.RepartitionedInputs.contains(input.GetInputIndex()) ||
                    (input.HasDqSourceStreamLookup() &&
                     input.GetDqSourceStreamLookup().GetShuffleMode() != NKqpProto::TKqpPhyCnDqSourceStreamLookup_EShuffleMode_MAP);
                const bool copy = !shuffle && inputGroup == stage.Group &&
                    (input.HasMap() || input.HasDqSourceStreamLookup() || input.HasStreamLookup() ||
                     input.HasSequencer() || input.HasVectorResolve());
                const auto sourceTasks = columns[inputGroup][nodeIdx];
                const auto targetTasks = columns[stage.Group][nodeIdx];
                totalChannels += copy ? sourceTasks + targetTasks
                    : sourceTasks * groupTotal[stage.Group] + targetTasks * groupTotal[inputGroup];
            }
        }
        return totalChannels;
    }

    for (TStageIdx stageIdx = 0; stageIdx < Stages.size(); ++stageIdx) {
        const auto& stage = Stages[stageIdx];
        const auto tasksOnNode = columns[stage.Group][nodeIdx];
        if (tasksOnNode == 0) {
            continue;
        }

        ui64 channelsPerTask = 0;

        // An edge within the same group is a copy connection: 1 local channel per task (the paired task is co-located).
        // An edge to another group is a full mesh: a channel to every task of the other stage.
        for (TStageIdx input : stage.Inputs) {
            const TGroupIdx inputGroup = Stages[input].Group;
            channelsPerTask += (inputGroup == stage.Group) ? 1 : groupTotal[inputGroup];
        }
        for (TStageIdx output : stage.Outputs) {
            const TGroupIdx outputGroup = Stages[output].Group;
            channelsPerTask += (outputGroup == stage.Group) ? 1 : groupTotal[outputGroup];
        }

        totalChannels += tasksOnNode * channelsPerTask;
    }

    return totalChannels;
}

TString TMaxTasksGraph::DumpToString() const {
    TStringStream out;

    out << "=== TMaxTasksGraph ===" << Endl;
    out << "MaxChannelsCount: " << MaxChannelsCount << Endl;

    out << "--- Nodes (" << NodesCount() << ") ---" << Endl;
    for (TNodeIdx n = 0; n < NodesCount(); ++n) {
        const auto& res = NodeResources[n];
        out << "  Node[" << n << "] (id=" << NodeIdByIdx[n] << ")"
            << " Memory=" << res.RemainsMemory
            << " Tasks=" << res.RemainsTasks
            << " DC=" << res.DataCenterId
            << Endl;
    }

    out << "--- Stages (" << Stages.size() << ") ---" << Endl;
    for (TStageIdx s = 0; s < Stages.size(); ++s) {
        const auto& stage = Stages[s];
        const char* typeName = stage.Type == FIXED ? "FIXED" : (stage.Type == COPY ? "COPY" : "ANY");

        out << "  Stage[" << s << "] (" << stage.Info->Id << ")"
            << " Type=" << typeName
            << " Group=" << stage.Group
            << " TotalTasks=" << stage.Tasks.size()
            << Endl;
        out << "    Inputs: [" << JoinSeq(", ", stage.Inputs) << "]" << Endl;
        out << "    Outputs: [" << JoinSeq(", ", stage.Outputs) << "]" << Endl;

        // Node histogram: tasks-on-a-node -> number of nodes hosting that many tasks of the stage. Same diagram the
        // tests assert via TTaskDistribution::NodeHistogram, so its output can be transcribed straight into the
        // per-stage expected tables.
        const auto& group = Groups[stage.Group];
        THashMap<TNodeIdx, size_t> perNode;
        for (size_t c = 0; c < stage.Tasks.size() && c < group.ColumnNodes.size(); ++c) {
            if (const auto& node = group.ColumnNodes[c]) {
                perNode[*node]++;
            }
        }
        std::map<size_t, size_t> histogram; // tasksOnNode -> nodeCount, ordered for stable output.
        for (const auto& [node, count] : perNode) {
            histogram[count]++;
        }
        out << "    Node histogram (tasksOnNode -> nodes): {";
        bool first = true;
        for (const auto& [tasksOnNode, nodeCount] : histogram) {
            out << (first ? " " : ", ") << tasksOnNode << " -> " << nodeCount;
            first = false;
        }
        out << " }" << Endl;
    }

    out << "--- Groups (" << Groups.size() << ") ---" << Endl;
    for (TGroupIdx g = 0; g < Groups.size(); ++g) {
        const auto& group = Groups[g];
        out << "  Group[" << g << "] Root=" << group.Root << (group.Fixed ? " FIXED" : "")
            << " Columns=" << group.ColumnNodes.size()
            << " ColumnCost={mem=" << group.ColumnCost.Memory << ", tasks=" << group.ColumnCost.Tasks << "}"
            << Endl;
        out << "    Columns per node:";
        TColumnsPerNode perNode(NodesCount(), 0);
        for (const auto& columnNode : group.ColumnNodes) {
            if (columnNode) {
                perNode[*columnNode]++;
            }
        }
        for (TNodeIdx n = 0; n < NodesCount(); ++n) {
            if (perNode[n] > 0) {
                out << " [node " << n << "]=" << perNode[n];
            }
        }
        out << Endl;
    }

    out << "=== End TMaxTasksGraph ===" << Endl;

    return out.Str();
}

void TMaxTasksGraph::CheckInvariants() const {
    Y_ENSURE(NodeIds.size() == NodeIdByIdx.size(),
        "NodeIds/NodeIdByIdx size mismatch: " << NodeIds.size() << " vs " << NodeIdByIdx.size());
    Y_ENSURE(NodeResources.size() == NodeIdByIdx.size(),
        "NodeResources/NodeIdByIdx size mismatch: " << NodeResources.size() << " vs " << NodeIdByIdx.size());
    Y_ENSURE(StageIds.size() == Stages.size(),
        "StageIds/Stages size mismatch: " << StageIds.size() << " vs " << Stages.size());

    for (TStageIdx s = 0; s < Stages.size(); ++s) {
        const auto& stage = Stages[s];

        Y_ENSURE(stage.Info, "Stage[" << s << "] has no StageInfo");
        Y_ENSURE(StageIds.at(stage.Info->Id) == s, "StageIds/Stages mismatch for stage idx " << s);
        Y_ENSURE(stage.Group < Groups.size(), "Stage[" << s << "].Group=" << stage.Group << " out of range");

        const auto& group = Groups[stage.Group];
        // While a stage is being filled its tasks grow up to the group's column count; the root grows in lockstep.
        Y_ENSURE(stage.Tasks.size() <= group.ColumnNodes.size(),
            "Stage[" << s << "] has more tasks (" << stage.Tasks.size() << ") than its group columns (" << group.ColumnNodes.size() << ")");
        if (s == group.Root) {
            Y_ENSURE(stage.Tasks.size() == group.ColumnNodes.size(),
                "Root stage[" << s << "] tasks (" << stage.Tasks.size() << ") != group columns (" << group.ColumnNodes.size() << ")");
            Y_ENSURE(!stage.Source.has_value(), "Root stage[" << s << "] must not have a Source");
        }

        // Source (group leader): points backwards, is never a COPY (normalized in AddStage), shares the same group.
        if (stage.Source) {
            Y_ENSURE(*stage.Source < s, "Stage[" << s << "].Source=" << *stage.Source << " must be < " << s);
            Y_ENSURE(Stages[*stage.Source].Type != COPY, "Stage[" << s << "].Source points to a COPY stage");
            Y_ENSURE(Stages[*stage.Source].Group == stage.Group, "Stage[" << s << "] is not in its Source's group");
        }
        if (stage.Type == COPY) {
            Y_ENSURE(stage.Source.has_value(), "COPY Stage[" << s << "] has no Source");
        }

        // Inputs/Outputs: topologically ordered and symmetric.
        for (TStageIdx in : stage.Inputs) {
            Y_ENSURE(in < s, "Inputs[" << s << "]=" << in << " must be < " << s << " (topological order)");
            const auto& outs = Stages[in].Outputs;
            Y_ENSURE(std::ranges::find(outs, s) != outs.end(),
                "Inputs[" << s << "] contains " << in << " but Outputs[" << in << "] does not contain " << s);
        }
        for (TStageIdx out : stage.Outputs) {
            Y_ENSURE(out > s, "Outputs[" << s << "]=" << out << " must be > " << s << " (topological order)");
            const auto& ins = Stages[out].Inputs;
            Y_ENSURE(std::ranges::find(ins, s) != ins.end(),
                "Outputs[" << s << "] contains " << out << " but Inputs[" << out << "] does not contain " << s);
        }
    }
}

} // namespace NKikimr::NKqp
