#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"
#include "schemeshard_pq_helpers.h"  // for PQGroupReserve
#include "common/validation.h"

#include <library/cpp/containers/absl/flat_hash_set.h>
#include <library/cpp/containers/top_keeper/top_keeper.h>

#include <ydb/core/base/auth.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/mind/hive/hive.h>
#include <ydb/core/persqueue/public/config.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range_sequence.h>
#include <ydb/core/persqueue/public/partition_index_generator/partition_index_generator.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/scheme/scheme_types_defs.h>

#include <ydb/services/lib/sharding/sharding.h>

#include <google/protobuf/util/message_differencer.h>

#include <format>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;
using google::protobuf::util::MessageDifferencer;

bool IsTableKeyStrictlyInsidePartition(const TString& key, const TMaybe<TTopicTabletInfo::TKeyRange>& partition,
        const TTopicTabletInfo::TKeySchema& keyTypes)
{
    TSerializedCellVec cells;
    if (!TSerializedCellVec::TryParse(key, cells) || !NValidation::IsValidTableKey(cells.GetCells(), keyTypes)) {
        return false;
    }

    auto compareWith = [&](const TString& bound) {
        const TSerializedCellVec boundCells(bound);
        return CompareTypedCellVectors(cells.GetCells().data(), boundCells.GetCells().data(), keyTypes.data(), keyTypes.size());
    };
    const TString minKey = TSerializedCellVec::Serialize(TVector<TCell>(keyTypes.size()));
    const bool afterStart = compareWith(partition && partition->FromBound ? *partition->FromBound : minKey) > 0;
    const bool beforeEnd = !partition || !partition->ToBound || compareWith(*partition->ToBound) < 0;
    return afterStart && beforeEnd;
}

bool ShouldCreateSiblingAtRootLevel(const ::NKikimrSchemeOp::TPersQueueGroupDescription_TPartitionSplit& split, const TTopicInfo::TPtr& topic) {
    // return if we should create one child at the root level in the case when another child already exists
    if (!split.GetCreateRootLevelSibling() || split.ChildPartitionIdsSize() == 0) {
        return false;
    }
    size_t existPartitions = 0;
    for (const ui32 childId : split.GetChildPartitionIds()) {
        existPartitions += topic->Partitions.contains(childId);
    }
    return (existPartitions > 0) && (existPartitions < split.ChildPartitionIdsSize());
}

std::expected<void, std::string> ValidateKeyRangeSequence(const auto& partitions) {
    TVector<NKikimr::NPQ::TPartitionKeyRangeView> bounds(Reserve(partitions.size()));
    for (const auto& partition : partitions) {
        bounds.push_back({
            .PartitionId = partition.GetPartition(),
            // views into the proto strings; MakeMaybe(const TString&) would make a TMaybe<TString> temporary
            .FromBound = partition.GetKeyRange().HasFromBound() ? MakeMaybe<TStringBuf>(partition.GetKeyRange().GetFromBound()) : Nothing(),
            .ToBound = partition.GetKeyRange().HasToBound() ? MakeMaybe<TStringBuf>(partition.GetKeyRange().GetToBound()) : Nothing(),
        });
    }
    return NKikimr::NPQ::ValidateKeyRangeSequence(bounds);
}

size_t CountTopicTotalPartitions(const TTopicInfo::TPtr& topic) {
    return topic->Partitions.size();
}

size_t CountTopicActivePartitions(const TTopicInfo::TPtr& topic) {
    size_t count = 0;
    for (const auto& [_, partition] : topic->Partitions) {
        if (partition->Status == NKikimrPQ::ETopicPartitionStatus::Active) {
            ++count;
        }
    }
    return count;
}

size_t ComputeAlterActivePartitionCount(
        const TTopicInfo::TPtr& topic,
        const TTopicInfo::TPtr& alterData)
{
    size_t count = CountTopicActivePartitions(topic);
    const auto& partitionsToAdd = alterData->PartitionsToAdd;
    const size_t partitionsToAddCount = partitionsToAdd.size();

    size_t parentCount = 0;
    absl::flat_hash_set<ui32> addedPartitionIds;
    addedPartitionIds.reserve(partitionsToAddCount * 2);
    for (const auto& partition : partitionsToAdd) {
        parentCount += partition.ParentPartitionIds.size();
        addedPartitionIds.insert(partition.PartitionId);
    }

    absl::flat_hash_set<ui32> deactivatedParents;
    deactivatedParents.reserve(parentCount * 2);
    for (const auto& partition : partitionsToAdd) {
        ++count;
        for (const ui32 parentId : partition.ParentPartitionIds) {
            if (deactivatedParents.emplace(parentId).second) {
                const auto parentIt = topic->Partitions.find(parentId);
                if (parentIt != topic->Partitions.end()
                    && parentIt->second->Status == NKikimrPQ::ETopicPartitionStatus::Active) {
                    --count;
                } else if (addedPartitionIds.contains(parentId)) {
                    --count;
                }
            }
        }
    }
    return count;
}

void ComputeAlterPartitionCounts(
        const TTopicInfo::TPtr& topic,
        TTopicInfo::TPtr alterData)
{
    alterData->TotalPartitionCount = CountTopicTotalPartitions(topic) + alterData->PartitionsToAdd.size();
    alterData->ActivePartitionCount = ComputeAlterActivePartitionCount(topic, alterData);
}

bool IsReplicationConsumerOnlyAlter(
        NKikimrPQ::TPQTabletConfig oldConfig,
        NKikimrPQ::TPQTabletConfig newConfig,
        const TTopicInfo& topic,
        const TTopicInfo& alterData,
        const NKikimrSchemeOp::TPersQueueGroupDescription& alter);

class TAlterPQ: public TSubOperation {
    virtual const char* Name() const override final { return "TAlterPQ"; }
    // Make sure we make decisions using a consistent runtime value
    static TTxState::ETxState NextState() {
        return TTxState::CreateParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return TTxState::ConfigureParts;
        case TTxState::ConfigureParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return MakeHolder<TCreateParts>(OperationId);
        case TTxState::ConfigureParts:
            return MakeHolder<NPQState::TConfigureParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<NPQState::TPropose>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    using TSubOperation::TSubOperation;

    TTopicInfo::TPtr ParseParams(
            TOperationContext& context,
            NKikimrPQ::TPQTabletConfig* tabletConfig,
            TTopicInfo::TPtr topic,
            const NKikimrSchemeOp::TPersQueueGroupDescription& alter,
            bool managedCdcTopic,
            TString& errStr)
    {
        bool splitMergeEnabled = NPQ::SplitMergeEnabled(*tabletConfig)
            && (!alter.HasPQTabletConfig() || !alter.GetPQTabletConfig().HasPartitionStrategy() || NPQ::SplitMergeEnabled(alter.GetPQTabletConfig()));

        TTopicInfo::TPtr params = new TTopicInfo();
        const bool hasKeySchema = tabletConfig->PartitionKeySchemaSize();
        const bool splitByPartitionKey = tabletConfig->GetSplitByPartitionKey();

        if (!splitMergeEnabled && (alter.MergeSize() || alter.SplitSize() || alter.RootPartitionBoundariesSize())) {
            errStr = "Split and merge operations disabled";
            return nullptr;
        }

        const bool changesRootBounds = alter.RootPartitionBoundariesSize() > 0;
        const auto& alterStrategy = alter.GetPQTabletConfig().GetPartitionStrategy();
        const bool changesStrategy = alterStrategy.HasPartitionStrategyType()
            && alterStrategy.GetPartitionStrategyType() != tabletConfig->GetPartitionStrategy().GetPartitionStrategyType();
        if (splitByPartitionKey && (changesRootBounds || changesStrategy)) {
            errStr = "Root partition bounds and the strategy of a topic split by partition key cannot change";
            return nullptr;
        }

        if (alter.RootPartitionBoundariesSize()) {
            for (const auto& set : alter.GetRootPartitionBoundaries()) {
                if (!set.HasPartition()) {
                    errStr = "Partition id for root partition bounds must be specified";
                    return nullptr;
                }
                if (!set.HasKeyRange() && alter.RootPartitionBoundariesSize() > 1) {
                    errStr = "KeyRange must be specified for root partition bounds";
                    return nullptr;
                }
            }
            if (auto result = ValidateKeyRangeSequence(alter.GetRootPartitionBoundaries()); !result.has_value()) {
                errStr = result.error();
                return nullptr;
            }
        }

        if (alter.SplitSize()) {
            for (const auto& split : alter.GetSplit()) {
                if (!split.HasPartition()) {
                    errStr = "Partition for split must be specified for split operation";
                    return nullptr;
                }
                if (!split.HasSplitBoundary()) {
                    errStr = "SplitBoundary must be specified for split operation";
                    return nullptr;
                }
                if (splitByPartitionKey && split.GetCreateRootLevelSibling()) {
                    errStr = "Root level siblings are not supported for topics split by partition key";
                    return nullptr;
                }
            }
        }
        if (alter.MergeSize()) {
            for (const auto& merge : alter.GetMerge()) {
                if (!merge.HasPartition()) {
                    errStr = "Partition for merge must be specified for merge operation";
                    return nullptr;
                }
                if (!merge.HasAdjacentPartition()) {
                    errStr = "AdjacentPartition for merge must be specified for merge operation";
                    return nullptr;
                }
            }
        }

        if (alter.HasTotalGroupCount()) {
            if (hasKeySchema) {
                errStr = "Cannot change partition count. Use split/merge instead";
                return nullptr;
            }

            ui32 totalGroupCount = alter.GetTotalGroupCount();
            if (!totalGroupCount) {
                errStr = Sprintf("Invalid total groups count specified: %u", totalGroupCount);
                return nullptr;
            }

            if (!splitMergeEnabled) {
                params->TotalGroupCount = totalGroupCount;
            }
        }
        if (alter.HasPQTabletConfig() && alter.GetPQTabletConfig().HasPartitionStrategy() && NPQ::SplitMergeEnabled(alter.GetPQTabletConfig())) {
            const auto strategy = alter.GetPQTabletConfig().GetPartitionStrategy();
            if (strategy.GetMaxPartitionCount() < strategy.GetMinPartitionCount()) {
                errStr = Sprintf("Invalid min and max partition count specified: %u > %u", strategy.GetMinPartitionCount(), strategy.GetMaxPartitionCount());
                return nullptr;
            }
            if (!tabletConfig->GetSplitByPartitionKey() && strategy.GetMinPartitionCount() > topic->ActivePartitionCount) { // request will increase active partitions
                if (alter.MergeSize() || alter.SplitSize() || alter.RootPartitionBoundariesSize()) {
                    errStr = Sprintf("Can't increase active partitions and Split/Merge or change root boundaries at the same time");
                    return nullptr;
                }
                if (!NPQ::SplitMergeEnabled(*tabletConfig) && topic->ActivePartitionCount != 1) {
                    errStr = Sprintf("Can't icrease active partitions and enable Split/Merge strategy at the same time");
                    return nullptr;
                }
            }
        }
        if (alter.HasPartitionPerTablet()) {
            const ui32 maxPartsPerTablet = alter.GetPartitionPerTablet();
            // A value inherited unchanged from the stored config may predate
            // the cap (older versions had no upper bound); reject only a
            // genuine change above the cap.
            const bool isZero = maxPartsPerTablet == 0;
            const bool isStoredValue = maxPartsPerTablet == topic->MaxPartsPerTablet;
            const bool aboveCap = maxPartsPerTablet > TSchemeShard::MaxPQTabletPartitionsCount;
            if (isZero || (aboveCap && !isStoredValue)) {
                errStr = Sprintf("Invalid partition per tablet count specified: %u", maxPartsPerTablet);
                return nullptr;
            }
            params->MaxPartsPerTablet = maxPartsPerTablet;
        }
        if (alter.HasPQTabletConfig()) {
            NKikimrPQ::TPQTabletConfig alterConfig = alter.GetPQTabletConfig();
            alterConfig.ClearPartitionIds();
            alterConfig.ClearPartitions();

            if (!CheckPersQueueConfig(alterConfig, false, &errStr)) {
                return nullptr;
            }

            if (!alterConfig.HasPartitionStrategy() && tabletConfig->HasPartitionStrategy()) {
                alterConfig.MutablePartitionStrategy()->CopyFrom(tabletConfig->GetPartitionStrategy());
            }

            if (alterConfig.GetPartitionConfig().HasLifetimeSeconds()) {
                const auto lifetimeSeconds = alterConfig.GetPartitionConfig().GetLifetimeSeconds();
                if (lifetimeSeconds <= 0 || (ui32)lifetimeSeconds > TSchemeShard::MaxPQLifetimeSeconds) {
                    errStr = TStringBuilder() << "Invalid retention period"
                        << ": specified: " << lifetimeSeconds << "s"
                        << ", min: " << 1 << "s"
                        << ", max: " << TSchemeShard::MaxPQLifetimeSeconds << "s";
                    return nullptr;
                }
            } else {
                alterConfig.MutablePartitionConfig()->SetLifetimeSeconds(tabletConfig->GetPartitionConfig().GetLifetimeSeconds());
            }

            if (alterConfig.GetPartitionConfig().ExplicitChannelProfilesSize() > 0) {
                // Validate explicit channel profiles alter attempt
                const auto& ecps = alterConfig.GetPartitionConfig().GetExplicitChannelProfiles();
                if (ecps.size() < 3 || ui32(ecps.size()) > NHive::MAX_TABLET_CHANNELS) {
                    errStr = Sprintf("ExplicitChannelProfiles has %u channels, should be [3 .. %lu]",
                                     ecps.size(),
                                     NHive::MAX_TABLET_CHANNELS);
                    return nullptr;
                }
                if (ecps.size() < tabletConfig->GetPartitionConfig().GetExplicitChannelProfiles().size()) {
                    errStr = Sprintf("ExplicitChannelProfiles has %u channels, should be at least %lu (current config)",
                                     ecps.size(),
                                     tabletConfig->GetPartitionConfig().ExplicitChannelProfilesSize());
                    return nullptr;
                }
            } else if (tabletConfig->GetPartitionConfig().ExplicitChannelProfilesSize() > 0) {
                // Make sure alter config has correct explicit channel profiles
                alterConfig.MutablePartitionConfig()->MutableExplicitChannelProfiles()->Swap(
                    tabletConfig->MutablePartitionConfig()->MutableExplicitChannelProfiles());
            }

            if (alterConfig.PartitionKeySchemaSize()) {
                errStr = "Cannot change key schema";
                return nullptr;
            }

            if (alterConfig.HasPartitionStrategy() && !NPQ::SplitMergeEnabled(alterConfig)
                && tabletConfig->HasPartitionStrategy() && NPQ::SplitMergeEnabled(*tabletConfig)) {
                errStr = TStringBuilder() << "Can`t disable auto partitioning.";
                return nullptr;
            }

            if (!alterConfig.HasPartitionStrategy() && tabletConfig->HasPartitionStrategy()) {
                alterConfig.MutablePartitionStrategy()->CopyFrom(tabletConfig->GetPartitionStrategy());
            }

            const auto& attrs = context.SS->PathsById.at(context.SS->RootPathId())->UserAttrs->Attrs;
            if (auto it = attrs.find("cloud_id"); it != attrs.end()) {
                alterConfig.SetYcCloudId(it->second);
            }
            if (auto it = attrs.find("folder_id"); it != attrs.end()) {
                alterConfig.SetYcFolderId(it->second);
            }
            if (auto it = attrs.find("database_id"); it != attrs.end()) {
                alterConfig.SetYdbDatabaseId(it->second);
            }
            if (auto it = attrs.find(NSchemeShard::ATTR_MONITORING_PROJECT_ID); it != attrs.end()) {
                alterConfig.SetMonitoringProjectId(it->second);
            }
            alterConfig.SetYdbDatabasePath(CanonizePath(context.SS->RootPathElements));

            if (alterConfig.HasOffloadConfig()) {
                // TODO: check validity
                auto* pathId = alterConfig.MutableOffloadConfig()->MutableIncrementalBackup()->MutableDstPathId();
                TPath::Resolve(alterConfig.GetOffloadConfig().GetIncrementalBackup().GetDstPath(), context.SS).Base()->PathId.ToProto(pathId);
            }

            if (managedCdcTopic) {
                const auto& consumer = tabletConfig->GetReplicationSourceConsumer();
                if (alterConfig.HasReplicationSourceConsumer() && alterConfig.GetReplicationSourceConsumer() != consumer) {
                    errStr = "Cannot change the replication source consumer of a managed CDC topic";
                    return nullptr;
                }
                alterConfig.SetReplicationSourceConsumer(consumer);
            }

            if (tabletConfig->HasId()) {
                // Never change an existing topic Id; preserve it together with its fill step.
                alterConfig.MutableId()->CopyFrom(tabletConfig->GetId());
            } else if (alterConfig.HasId() && AppData()->FeatureFlags.GetEnableTopicSourceIdMappingById()
                && !AppData()->PQConfig.GetTopicsAreFirstClassCitizen()) {
                // Federation back-fill: the Id is filled by this alter only for federation topics.
                // FirstClassCitizen topics get their Id at create time, not via alter.
                // Leave TxStep unset, it is stamped with the exact plan step at NPQState::TPropose::PersistState.
                alterConfig.MutableId()->ClearTxStep();
            } else {
                alterConfig.ClearId();
            }

            alterConfig.MutablePartitionKeySchema()->Swap(tabletConfig->MutablePartitionKeySchema());
            alterConfig.ClearSplitByPartitionKey();
            if (splitByPartitionKey) {
                alterConfig.SetSplitByPartitionKey(true);
            }
            Y_PROTOBUF_SUPPRESS_NODISCARD alterConfig.SerializeToString(&params->TabletConfig);
            alterConfig.Swap(tabletConfig);
        }
        if (alter.PartitionsToDeleteSize()) {
            errStr = Sprintf("deletion of partitions is not supported yet");
            return nullptr;
        }
        if (alter.PartitionsToAddSize()) {
            if (hasKeySchema || splitMergeEnabled) {
                errStr = "Cannot change partition count. Use split/merge instead";
                return nullptr;
            }

            if (params->TotalGroupCount) {
                errStr = Sprintf("providing TotalGroupCount and PartitionsToAdd at the same time is forbidden");
                return nullptr;
            }

            THashSet<ui32> parts;
            for (const auto& p : alter.GetPartitionsToAdd()) {
                if (!parts.insert(p.GetPartitionId()).second) {
                    errStr = TStringBuilder()
                            << "providing partition " <<  p.GetPartitionId() << " several times in PartitionsToAdd is forbidden";
                    return nullptr;
                }
                params->PartitionsToAdd.emplace_back(p.GetPartitionId(), p.GetGroupId());
            }
        }
        if (alter.HasBootstrapConfig()) {
            errStr = "Bootstrap config can be passed only upon creation";
            return nullptr;
        }
        return params;
    }

    TTxState& PrepareChanges(
            TOperationId operationId,
            const TPath& path,
            TTopicInfo::TPtr pqGroup,
            ui64 shardsToCreate,
            const TChannelsBindings& rbChannelsBinding,
            const TChannelsBindings& pqChannelsBinding,
            TOperationContext& context,
            const NKikimrPQ::TPQTabletConfig& tabletConfig,
            const NKikimrPQ::TPQTabletConfig& newTabletConfig)
    {
        TPathElement::TPtr item = path.Base();
        NIceDb::TNiceDb db(context.GetDB());

        item->LastTxId = operationId.GetTxId();
        item->PathState = TPathElement::EPathState::EPathStateAlter;

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxAlterPQGroup, item->PathId);
        txState.State = TTxState::CreateParts;

        bool needMoreShards = ApplySharding(operationId.GetTxId(), item->PathId, pqGroup, txState, rbChannelsBinding, pqChannelsBinding, context);
        if (needMoreShards) {
            context.SS->PersistUpdateNextShardIdx(db);
        }

        bool splitMergeWasDisabled = NKikimr::NPQ::SplitMergeEnabled(tabletConfig)
                && !NKikimr::NPQ::SplitMergeEnabled(newTabletConfig);
        bool splitMergeWasEnabled = !NKikimr::NPQ::SplitMergeEnabled(tabletConfig)
                && NKikimr::NPQ::SplitMergeEnabled(newTabletConfig);

        if (splitMergeWasEnabled) {
            auto partitions = pqGroup->GetPartitions();

            TString prevBound;
            for (size_t i = 0; i < partitions.size(); ++i) {
                auto* partitionInfo = partitions[i].second;
                if (i) {
                    partitionInfo->KeyRange.ConstructInPlace();
                    partitionInfo->KeyRange->FromBound = prevBound;
                }
                if (i != (partitions.size() - 1)) {
                    if (!partitionInfo->KeyRange) {
                        partitionInfo->KeyRange.ConstructInPlace();
                    }
                    auto range = NDataStreams::V1::RangeFromShardNumber(i, partitions.size());
                    prevBound = NPQ::AsKeyBound(range.End);
                    partitionInfo->KeyRange->ToBound = prevBound;
                }

                context.SS->PersistPersQueue(db, item->PathId, partitions[i].first, *partitionInfo);
            }
        } else {
            for (auto& [shardIdx, tabletInfo] : pqGroup->Shards) {
                for (const auto& partitionInfo : tabletInfo->Partitions) {
                    if (splitMergeWasDisabled) {
                        // clear all splitmerge fields
                        partitionInfo->Status = NKikimrPQ::ETopicPartitionStatus::Active;
                        partitionInfo->KeyRange.Clear();
                        partitionInfo->ParentPartitionIds.clear();
                        partitionInfo->ChildPartitionIds.clear();
                    } else if (const auto* range = pqGroup->AlterData->KeyRangesToChange.FindPtr(partitionInfo->PqId)) {
                        partitionInfo->KeyRange = *range;
                    }
                    context.SS->PersistPersQueue(db, item->PathId, shardIdx, *partitionInfo.Get());
                }
            }
        }

        context.SS->PersistAddPersQueueGroupAlter(db, item->PathId, pqGroup->AlterData);

        context.SS->PersistTxState(db, operationId);
        ui64 checkShardsToCreate = 0;
        for (auto shard : txState.Shards) {
            if (shard.Operation == TTxState::CreateParts) {
                TShardInfo& shardInfo = context.SS->ShardInfos[shard.Idx];
                context.SS->PersistShardMapping(db, shard.Idx, shardInfo.TabletID, item->PathId, operationId.GetTxId(), shard.TabletType);
                switch (shard.TabletType) {
                    case ETabletType::PersQueueReadBalancer:
                        context.SS->PersistChannelsBinding(db, shard.Idx, rbChannelsBinding);
                        context.SS->TabletCounters->Simple()[COUNTER_PQ_RB_SHARD_COUNT].Add(1);
                        break;
                    default:
                        context.SS->PersistChannelsBinding(db, shard.Idx, pqChannelsBinding);
                        context.SS->TabletCounters->Simple()[COUNTER_PQ_SHARD_COUNT].Add(1);
                        break;
                }
                if (!shardInfo.TabletID) {
                    ++checkShardsToCreate;
                }
            }
        }
        Y_ABORT_UNLESS(shardsToCreate == checkShardsToCreate);

        return txState;
    }

    static bool IsChannelsEqual(const TChannelsBindings& a, const TChannelsBindings& b) {
        // for some reason, the default equality operator doesn't work with this proto message
        return std::equal(a.begin(), a.end(), b.begin(), b.end(),
                          [](const NKikimrStoragePool::TChannelBind& a, const NKikimrStoragePool::TChannelBind& b) -> bool {
                            return a.storagepoolname() == b.storagepoolname()
                                    && a.iops() == b.iops()
                                    && a.throughput() == b.throughput()
                                    && a.size() == b.size();
                          });
    }

    static bool IsShardRequiresRecreation(const TShardInfo& actual, const TShardInfo& requested) {
        if (actual.BindedChannels.size() < requested.BindedChannels.size()) {
            return true;
        }
        if (actual.BindedChannels.size() == requested.BindedChannels.size()
            && !IsChannelsEqual(actual.BindedChannels, requested.BindedChannels)) {
            return true;
        }
        return false;
    }

    bool ApplySharding(
            TTxId txId,
            const TPathId& pathId,
            TTopicInfo::TPtr pqGroup,
            TTxState& txState,
            const TChannelsBindings& rbBindedChannels,
            const TChannelsBindings& pqBindedChannels,
            TOperationContext& context)
    {
        TShardInfo defaultShardInfo = TShardInfo::PersQShardInfo(txId, pathId);
        defaultShardInfo.BindedChannels = pqBindedChannels;

        YDB_LOG_DEBUG_CTX(context.Ctx, "AlterPQGroup",
            {"txId", txId},
            {"alterVersion", pqGroup->AlterData->AlterVersion},
            {"totalPartitionCount", pqGroup->TotalPartitionCount},
            {"alterTotalPartitionCount", pqGroup->AlterData->TotalPartitionCount},
            {"totalGroupCount", pqGroup->TotalGroupCount},
            {"alterTotalGroupCount", pqGroup->AlterData->TotalGroupCount},
            {"maxPartsPerTablet", pqGroup->MaxPartsPerTablet},
            {"alterMaxPartsPerTablet", pqGroup->AlterData->MaxPartsPerTablet},
            {"partitionsToAdd", pqGroup->AlterData->PartitionsToAdd.size()},
            {"partitionsToDelete", pqGroup->AlterData->PartitionsToDelete.size()},
        );

        // Leave pqGroup->AlterVersion unchanged. It will be updated in TxPlanStep.
        ui32 shardsNeeded = pqGroup->AlterData->ExpectedShardCount();
        ui32 shardsCurrent = pqGroup->ShardCount();
        if (shardsNeeded < shardsCurrent) // can't reduce counts
            shardsNeeded = shardsCurrent;

        ui32 pqShardsToCreate = shardsNeeded - shardsCurrent;

        txState.Shards.reserve(shardsNeeded);

        ui32 shardsToCreate = pqShardsToCreate;

        bool hasBalancer = pqGroup->HasBalancer();
        if (!hasBalancer) {
            shardsToCreate += 1;
        }

        // reconfig old shards
        for (auto& shard : pqGroup->Shards) {
            auto shardIdx = shard.first;
            auto& shardInfo = context.SS->ShardInfos[shardIdx];

            if (IsShardRequiresRecreation(shardInfo, defaultShardInfo)) {
                txState.Shards.emplace_back(shardIdx, ETabletType::PersQueue, TTxState::CreateParts);
                shardInfo.CurrentTxId = defaultShardInfo.CurrentTxId;
                shardInfo.BindedChannels = defaultShardInfo.BindedChannels;
            } else {
                txState.Shards.emplace_back(shardIdx, ETabletType::PersQueue, TTxState::ConfigureParts);
            }
        }

        // create new shards
        const auto startShardIdx = context.SS->ReserveShardIdxs(shardsToCreate);
        for (ui64 i = 0; i < pqShardsToCreate; ++i) {
            const auto idx = context.SS->NextShardIdx(startShardIdx, i);
            txState.Shards.emplace_back(idx, ETabletType::PersQueue, TTxState::CreateParts);

            context.SS->RegisterShardInfo(idx, defaultShardInfo);
            pqGroup->Shards[idx] = new TTopicTabletInfo();
        }

        if (!hasBalancer) {
            const auto idx = context.SS->NextShardIdx(startShardIdx, pqShardsToCreate);
            pqGroup->BalancerShardIdx = idx;
            txState.Shards.emplace_back(idx, ETabletType::PersQueueReadBalancer, TTxState::CreateParts);
            context.SS->RegisterShardInfo(idx,
                defaultShardInfo
                    .WithTabletType(ETabletType::PersQueueReadBalancer)
                    .WithBindedChannels(rbBindedChannels));
        } else {
            auto shardIdx = pqGroup->BalancerShardIdx;
            txState.Shards.emplace_back(shardIdx, ETabletType::PersQueueReadBalancer, TTxState::ConfigureParts);
        }

        YDB_LOG_DEBUG_CTX(context.Ctx, "AlterPQGroup shard count changed",
            {"txId", txId},
            {"shardsCurrent", shardsCurrent},
            {"shardsNeeded", shardsNeeded},
            {"startShardIdx", startShardIdx},
            {"hasBalancer", hasBalancer},
        );

        if (!pqGroup->AlterData->PartitionsToAdd.empty()) {
            ReassignIds(pqGroup);
        }
        return shardsToCreate > 0;
    }

    void ReassignIds(TTopicInfo::TPtr pqGroup) {
        Y_ABORT_UNLESS(pqGroup->TotalPartitionCount >= pqGroup->TotalGroupCount);
        ui32 numOld = pqGroup->TotalPartitionCount;
        ui32 numNew = pqGroup->AlterData->PartitionsToAdd.size() + numOld;
        //ui32 maxPerPart = pqGroup->AlterData->MaxPartsPerTablet;
        ui32 average = numNew / pqGroup->Shards.size(); // TODO: not optimal
        if (numNew % pqGroup->Shards.size())
            ++average;
        ui64 alterVersion = pqGroup->AlterData->AlterVersion;

        auto it = pqGroup->Shards.begin();

        for (const auto& p : pqGroup->AlterData->PartitionsToAdd) {
            auto partition = MakeHolder<TTopicTabletInfo::TTopicPartitionInfo>();
            partition->PqId = p.PartitionId;
            partition->GroupId = p.GroupId;
            partition->KeyRange = p.KeyRange;
            partition->AlterVersion = alterVersion;
            partition->CreateVersion = alterVersion;
            partition->Status = NKikimrPQ::ETopicPartitionStatus::Active;
            partition->CreationTimestamp = TInstant::Seconds(TAppData::TimeProvider->Now().Seconds());
            for (const auto parent : p.ParentPartitionIds) {
                partition->ParentPartitionIds.emplace(parent);
            }
            while (it->second->Partitions.size() >= average) {
                ++it;
            }

            for (const auto parentId : partition->ParentPartitionIds) {
                auto* parent = pqGroup->Partitions[parentId];
                parent->Status = NKikimrPQ::ETopicPartitionStatus::Inactive;
                parent->AlterVersion = alterVersion;
            }

            pqGroup->AddPartition(it->first, partition.Release());
        }
        pqGroup->InitSplitMergeGraph();
    }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto& alter = Transaction.GetAlterPersQueueGroup();

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& name = alter.GetName();
        const TPathId pathId = alter.HasPathId() ? context.SS->MakeLocalId(alter.GetPathId()) : InvalidPathId;

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
            {"pathId", pathId},
        );


        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        TString errStr;

        if (!alter.HasName() && !alter.HasPathId()) {
            errStr = "Neither topic name nor pathId in Alter";
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        TPath path = alter.HasPathId()
            ? TPath::Init(pathId, context.SS)
            : TPath::Resolve(parentPathStr, context.SS).Dive(name);

        {
            TPath::TChecker checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .IsPQGroup()
                .NotUnderOperation();

            if (!Transaction.GetAllowAccessToPrivatePaths() && !Transaction.GetInternal()) {
                checks.IsCommonSensePath();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        TTopicInfo::TPtr topic = context.SS->Topics.at(path.Base()->PathId);
        Y_ABORT_UNLESS(topic);

        if (topic->AlterVersion == 0) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "PQGroup is not created yet");
            return result;
        }
        if (topic->AlterData) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "There's another Alter in flight");
            return result;
        }

        NKikimrPQ::TPQTabletConfig tabletConfig = topic->GetTabletConfig();
        NKikimrPQ::TPQTabletConfig newTabletConfig = tabletConfig;

        const auto streamPath = path.Parent();
        const bool cdcTopic = streamPath.IsCdcStream();
        const bool managedCdcTopic = cdcTopic && !tabletConfig.GetReplicationSourceConsumer().empty();
        const bool attachCdcTopic = cdcTopic && !managedCdcTopic
            && !alter.GetPQTabletConfig().GetReplicationSourceConsumer().empty();
        TTopicInfo::TPtr alterData = ParseParams(context, &newTabletConfig, topic, alter, managedCdcTopic, errStr);

        if (!alterData) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        if (AppData()->FeatureFlags.GetEnableClientSchemaRestrictions()
            && !IsClientSchemaModificationAllowed(AppData(), context.UserToken.Get()))
        {
            const bool replicationFeed = NSchemeShard::IsAsyncReplicationFeed(streamPath);
            if (!replicationFeed && !IsReplicationConsumerOnlyAlter(tabletConfig, newTabletConfig, *topic, *alterData, alter)) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, ClientSchemaModificationsDisabled);
                return result;
            }
        }

        if (cdcTopic && alter.MergeSize() && tabletConfig.GetSplitByPartitionKey()
            && context.SS->CdcStreams.at(streamPath.Base()->PathId)->SchemaChanges)
        {
            result->SetError(NKikimrScheme::StatusPreconditionFailed,
                "Partitions of a key range CDC topic with schema changes cannot be merged");
            return result;
        }

        const auto& oldPartition = tabletConfig.GetPartitionConfig();
        const auto& newPartition = newTabletConfig.GetPartitionConfig();
        const bool stopped = !oldPartition.HasMirrorFrom() && !newPartition.HasMirrorFrom();
        const bool configureManagedMirror = managedCdcTopic && !stopped
            && (Transaction.HasExpectedReplicationOwnerPathId()
                || oldPartition.HasMirrorFrom() != newPartition.HasMirrorFrom()
                || !MessageDifferencer::Equals(oldPartition.GetMirrorFrom(), newPartition.GetMirrorFrom()));

        if (attachCdcTopic || configureManagedMirror) {
            const auto tablePath = streamPath.Parent();
            const auto checks = tablePath.Check();
            checks
                .NotEmpty()
                .IsResolved()
                .IsAtLocalSchemeShard()
                .NotDeleted()
                .IsTable()
                .NotUnderOperation();
            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }

            const auto table = context.SS->Tables.at(tablePath.Base()->PathId);
            const auto& config = table->ReplicationConfig();
            const auto stream = context.SS->CdcStreams.at(streamPath.Base()->PathId);
            const auto expectedOwner = TPathId::FromProto(Transaction.GetExpectedReplicationOwnerPathId());
            if (!Transaction.GetInternal() || !expectedOwner.OwnerId || !expectedOwner.LocalPathId
                || !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) != expectedOwner
                || config.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY
                || stream->State != NKikimrSchemeOp::ECdcStreamStateDisabled)
            {
                result->SetError(NKikimrScheme::StatusPreconditionFailed,
                    "Managed CDC attachment and mirroring require a Disabled stream and the current replica table owner");
                return result;
            }

            const bool partitionHeartbeats = stream->ResolvedTimestamps != TDuration::Zero();
            if (attachCdcTopic && (partitionHeartbeats || stream->SchemaChanges)) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed,
                    "Managed CDC attachment does not support partition heartbeats or schema changes");
                return result;
            }
        }

        if (attachCdcTopic && !stopped) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed,
                "Managed CDC attachment requires a stopped topic");
            return result;
        }

        // do not change if not set
        if (!alterData->TotalGroupCount) {
            alterData->TotalGroupCount = topic->TotalGroupCount;
        }

        if (!alterData->MaxPartsPerTablet) {
            alterData->MaxPartsPerTablet = topic->MaxPartsPerTablet;
        }

        if (alterData->TotalGroupCount < topic->TotalGroupCount) {
            errStr = TStringBuilder() << "Invalid total groups count specified: " << alterData->TotalGroupCount
                                      << " vs " << topic->TotalGroupCount << " (current)";
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        bool splitMergeEnabled = NKikimr::NPQ::SplitMergeEnabled(tabletConfig)
                && NKikimr::NPQ::SplitMergeEnabled(newTabletConfig);

        THashSet<ui32> involvedPartitions;
        if (splitMergeEnabled) {
            auto Hex = [](const auto& value) {
                return HexText(TBasicStringBuf(value));
            };

            NKikimr::NPQ::TPartitionIndexGenerator indexGenerator(topic->NextPartitionId);
            for (const auto& set : alter.GetRootPartitionBoundaries()) {
                const auto reserve = indexGenerator.ReservePartitionIndex(set.GetPartition(), set.GetPartition(), !set.GetCreatePartition());
                if (!reserve.has_value()) {
                    errStr = TStringBuilder() << "Set root partition boundaries: " << reserve.error();
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
            }
            for (const auto& split : alter.GetSplit()) {
                for (const ui32 childId : split.GetChildPartitionIds()) {
                    const auto reserve = indexGenerator.ReservePartitionIndex(childId, split.GetPartition(), ShouldCreateSiblingAtRootLevel(split, topic));
                    if (!reserve.has_value()) {
                        errStr = TStringBuilder() << "Split with prescribed partition ids: " << reserve.error();
                        result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                        return result;
                    }
                }
            }
            for (const auto& merge : alter.GetMerge()) {
                if (merge.HasChildPartitionId()) {
                    const auto reserve = indexGenerator.ReservePartitionIndex(merge.GetChildPartitionId(), merge.GetPartition(), false);
                    if (!reserve.has_value()) {
                        errStr = TStringBuilder() << "Merge with prescribed partition id: " << reserve.error();
                        result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                        return result;
                    }
                }
            }
            if (alter.RootPartitionBoundariesSize()) {
                const size_t rootPartitionsCnt = std::ranges::count_if(topic->Partitions, [](const auto& pair) { return pair.second->ParentPartitionIds.empty();});
                if (rootPartitionsCnt > alter.RootPartitionBoundariesSize()) {
                    errStr = std::format("Only {} root partitions has new bounds, required: {}",  alter.RootPartitionBoundariesSize(), rootPartitionsCnt);
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                for (const auto& set : alter.GetRootPartitionBoundaries()) {
                    const auto partitionId = set.GetPartition();
                    if (!set.HasKeyRange() && alter.RootPartitionBoundariesSize() > 1) {
                        errStr = std::format("Partition #{} doesn't have KeyRange", partitionId);
                        result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                        return result;
                    }
                    const TMaybe<TTopicTabletInfo::TKeyRange> range = !set.HasKeyRange()
                        ? Nothing()
                        : MakeMaybe(TTopicTabletInfo::TKeyRange{
                            .FromBound = set.GetKeyRange().HasFromBound() ? MakeMaybe(set.GetKeyRange().GetFromBound()) : Nothing(),
                            .ToBound = set.GetKeyRange().HasToBound() ? MakeMaybe(set.GetKeyRange().GetToBound()) : Nothing(),
                        });
                    if (const TTopicTabletInfo::TTopicPartitionInfo* prevPart = topic->Partitions.Value(partitionId, nullptr)) {
                        const auto partitionIdIndex = indexGenerator.GetNextReservedId(partitionId);
                        if (!partitionIdIndex.has_value()) {
                            errStr = TStringBuilder() << "Set partition bounds:  " << partitionIdIndex.error();
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                        if (set.GetCreatePartition()) {
                            errStr = TStringBuilder() << "Partition already exists: " << partitionId;
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                        if (!prevPart->ParentPartitionIds.empty()) {
                            errStr = TStringBuilder() << "Unable to change bounds of non-root partition: " << partitionId;
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                        auto [_, unique] = alterData->KeyRangesToChange.emplace(prevPart->PqId, range);
                        if (!unique) {
                            errStr = std::format("Multiple bounds modifications for the partition {}", partitionId);
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                    } else {
                        if (!set.GetCreatePartition()) {
                            errStr = TStringBuilder() << "Cannot set bounds of non-existing partition: " << partitionId;
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                        const auto partitionIdIndex = indexGenerator.GetNextReservedId(partitionId);
                        if (!partitionIdIndex.has_value()) {
                            errStr = TStringBuilder() << "Create new partition with bounds:  " << partitionIdIndex.error();
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                        alterData->PartitionsToAdd.emplace_back(partitionIdIndex.value(), partitionIdIndex.value() + 1, range);
                        alterData->TotalGroupCount += 1;
                    }
                }
            }

            for (const auto& split : alter.GetSplit()) {
                alterData->TotalGroupCount += 2;

                const auto splittedPartitionId = split.GetPartition();
                if (!topic->Partitions.contains(splittedPartitionId)) {
                    errStr = TStringBuilder() << "Splitting partition does not exists: " << splittedPartitionId;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                if (!involvedPartitions.emplace(splittedPartitionId).second) {
                    errStr = TStringBuilder()
                             << "Partition can be involved only in one split/merge operation: " << splittedPartitionId;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }

                auto splittedPartition = topic->Partitions[splittedPartitionId];
                if (splittedPartition->Status != NKikimrPQ::ETopicPartitionStatus::Active) {
                    errStr = TStringBuilder() << "Invalid partition status: " << (ui32)splittedPartition->Status;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }

                auto splitBoundary = split.GetSplitBoundary();
                if (splitBoundary.empty()) {
                    errStr = TStringBuilder() << "Split boundary is empty";
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                const auto keyRange = splittedPartition->KeyRange;
                if (tabletConfig.GetSplitByPartitionKey()) {
                    if (!IsTableKeyStrictlyInsidePartition(splitBoundary, keyRange, topic->KeySchema)) {
                        result->SetError(NKikimrScheme::StatusInvalidParameter,
                            "Split boundary must be a table key strictly inside the partition");
                        return result;
                    }
                } else if (keyRange) {
                    if (keyRange->FromBound && splitBoundary <= *keyRange->FromBound) {
                        errStr = TStringBuilder()
                                 << "Split boundary less or equals FromBound of partition: '" << Hex(splitBoundary)
                                 << "' <= '" << Hex(*keyRange->FromBound) << "'";
                        result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                        return result;
                    }
                    if (keyRange->ToBound && splitBoundary >= *keyRange->ToBound) {
                        errStr = TStringBuilder()
                                 << "Split boundary greate or equals ToBound of partition: '" << Hex(splitBoundary)
                                 << "' >= '" << Hex(*keyRange->ToBound)
                                 << "' (FromBound is '" << Hex(keyRange->FromBound ? *keyRange->FromBound : TString{}) << "')";
                        result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                        return result;
                    }
                }
                if (!EqualToOneOf(split.ChildPartitionIdsSize(), 0u, 2u)) {
                    errStr = TStringBuilder()
                             << "Invalid number of child partitions: " << split.ChildPartitionIdsSize();
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }

                const THashSet<ui32> parents{splittedPartitionId};
                const TTopicTabletInfo::TKeyRange childRange[2]{
                    {
                        .FromBound = keyRange ? keyRange->FromBound : Nothing(),
                        .ToBound = splitBoundary,
                    },
                    {
                        .FromBound = splitBoundary,
                        .ToBound = keyRange ? keyRange->ToBound : Nothing(),
                    },
                };

                for (const size_t childIndex : {0, 1}) {
                    const TTopicTabletInfo::TKeyRange& range = childRange[childIndex];
                    const TMaybe<ui32> prescribedChildPartitionId = childIndex < split.ChildPartitionIdsSize() ? MakeMaybe(split.GetChildPartitionIds(childIndex)) : Nothing();
                    const auto childPartitionId = prescribedChildPartitionId.Defined()
                                                      ? indexGenerator.GetNextReservedId(*prescribedChildPartitionId)
                                                      : indexGenerator.GetNextUnreservedId();
                    if (!childPartitionId.has_value()) {
                        errStr = TStringBuilder() << "Split with prescribed partition ids: " << childPartitionId.error();
                        result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                        return result;
                    }
                    if (prescribedChildPartitionId && ShouldCreateSiblingAtRootLevel(split, topic)) [[unlikely]] {
                        if (topic->Partitions.contains(*prescribedChildPartitionId)) {
                            YDB_LOG_TRACE_CTX(context.Ctx, std::format("Skipping split partition {} because child partition {} exists",
                                                    splittedPartitionId, *prescribedChildPartitionId));
                            alterData->TotalGroupCount -= 1;
                        } else {
                            YDB_LOG_TRACE_CTX(context.Ctx, std::format("Skipping split partition {}. Create new partition {}",
                                                    splittedPartitionId, *prescribedChildPartitionId));
                            alterData->PartitionsToAdd.emplace_back(childPartitionId.value(), childPartitionId.value() + 1);
                        }
                    } else {
                        alterData->PartitionsToAdd.emplace_back(childPartitionId.value(), childPartitionId.value() + 1, range, parents);
                    }
                }
            }
            for (const auto& merge : alter.GetMerge()) {
                alterData->TotalGroupCount += 1;

                const auto partitionId = merge.GetPartition();
                if (!topic->Partitions.contains(partitionId)) {
                    errStr = TStringBuilder() << "Merging partition does not exists: " << partitionId;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                if (!involvedPartitions.emplace(partitionId).second) {
                    errStr = TStringBuilder()
                             << "Partition can be involved only in one split/merge operation: " << partitionId;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                auto partition = topic->Partitions[partitionId];
                if (partition->Status != NKikimrPQ::ETopicPartitionStatus::Active) {
                    errStr = TStringBuilder() << "Invalid partition status: " << (ui32)partition->Status;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }

                const auto adjacentPartitionId = merge.GetAdjacentPartition();
                if (!topic->Partitions.contains(adjacentPartitionId)) {
                    errStr = TStringBuilder() << "Invalid adjacent partition for merge: " << adjacentPartitionId;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                if (!involvedPartitions.emplace(adjacentPartitionId).second) {
                    errStr = TStringBuilder()
                             << "Partition can be involved only in one split/merge operation: " << adjacentPartitionId;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                auto adjacentPartition = topic->Partitions[adjacentPartitionId];
                if (adjacentPartition->Status != NKikimrPQ::ETopicPartitionStatus::Active) {
                    errStr = TStringBuilder()
                             << "Invalid adjacent partition status: " << (ui32)adjacentPartition->Status;
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }

                if (!partition->KeyRange || !adjacentPartition->KeyRange) {
                    errStr = TStringBuilder() << "You cannot merge non-contiguous partitions";
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }

                NKikimr::NSchemeShard::TTopicTabletInfo::TTopicPartitionInfo *left, *right;
                if (partition->KeyRange->FromBound && adjacentPartition->KeyRange->ToBound &&
                    *partition->KeyRange->FromBound == *adjacentPartition->KeyRange->ToBound) {
                    left = adjacentPartition;
                    right = partition;
                } else if (partition->KeyRange->ToBound && adjacentPartition->KeyRange->FromBound &&
                           *partition->KeyRange->ToBound == *adjacentPartition->KeyRange->FromBound) {
                    left = partition;
                    right = adjacentPartition;
                } else {
                    errStr = TStringBuilder() << "You cannot merge non-contiguous partitions";
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }

                THashSet<ui32> parents{partitionId, adjacentPartitionId};

                TTopicTabletInfo::TKeyRange range;
                range.FromBound = left->KeyRange->FromBound;
                range.ToBound = right->KeyRange->ToBound;

                TMaybe<TTopicTabletInfo::TKeyRange> rangem;
                if (range.FromBound || range.ToBound) {
                    rangem = range;
                }

                const auto childPartitionId = merge.HasChildPartitionId()
                                                  ? indexGenerator.GetNextReservedId(merge.GetChildPartitionId())
                                                  : indexGenerator.GetNextUnreservedId();
                if (!childPartitionId.has_value()) {
                    errStr = TStringBuilder() << "Merge with prescribed partition ids: " << childPartitionId.error();
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                alterData->PartitionsToAdd.emplace_back(childPartitionId.value(), childPartitionId.value() + 1, rangem, parents);
            }

            if (alter.HasPQTabletConfig() && alter.GetPQTabletConfig().HasPartitionStrategy()) {
                size_t activePartitionCount = CountTopicActivePartitions(topic);
                auto requestedMinPartitionCount = alter.GetPQTabletConfig().GetPartitionStrategy().GetMinPartitionCount();
                const bool splitByPartitionKey = tabletConfig.GetSplitByPartitionKey();
                if (splitByPartitionKey && requestedMinPartitionCount > tabletConfig.GetPartitionStrategy().GetMinPartitionCount()) {
                    errStr = "Increasing the minimum partition count is not supported for topics split by partition key";
                    result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                    return result;
                }
                if (!splitByPartitionKey && requestedMinPartitionCount > activePartitionCount) {
                    // select exisisting active partitions for split
                    auto numPartitionsToSplit = requestedMinPartitionCount - activePartitionCount;
                    struct TPartitionsComparer {
                        bool operator()(const TTopicTabletInfo::TTopicPartitionInfo* lhs, const TTopicTabletInfo::TTopicPartitionInfo* rhs) const {
                            return lhs->ParentPartitionIds.size() < rhs->ParentPartitionIds.size(); // for now simply sort by number of parents
                        }
                    };
                    TTopKeeper<const TTopicTabletInfo::TTopicPartitionInfo*, TPartitionsComparer> partitionsToSplit(numPartitionsToSplit);
                    for (const auto& [partitionId, partition] : topic->Partitions) {
                        if (partition->Status == NKikimrPQ::ETopicPartitionStatus::Active) {
                             partitionsToSplit.Insert(partition);
                        }
                    }

                    // splitter routine
                    auto SplitPartition = [&](const TTopicTabletInfo::TKeyRange& keyRange, ui32 parentPartitionId,
                            TVector<NKikimr::NSchemeShard::TTopicInfo::TPartitionToAdd>& container) -> std::expected<void, TString>
                    {
                        auto splitBoundary = NKikimr::NPQ::MiddleOf(keyRange.FromBound.GetOrElse(""), keyRange.ToBound.GetOrElse(""));

                        if (!involvedPartitions.emplace(parentPartitionId).second) {
                            return std::unexpected(TStringBuilder()
                                    << "Partition can be involved only in one split/merge operation: " << parentPartitionId);
                        }
                        const THashSet<ui32> parents{parentPartitionId};
                        const TTopicTabletInfo::TKeyRange childRange[2]{
                            {
                                .FromBound = keyRange.FromBound,
                                .ToBound = splitBoundary,
                            },
                            {
                                .FromBound = splitBoundary,
                                .ToBound = keyRange.ToBound,
                            },
                        };

                        for (const size_t childIndex : {0, 1}) {
                            const TTopicTabletInfo::TKeyRange& range = childRange[childIndex];
                            const auto childPartitionId = indexGenerator.GetNextUnreservedId();
                            if (!childPartitionId.has_value()) {
                                return std::unexpected("error in reserving next partition ID");
                            }
                            container.emplace_back(childPartitionId.value(), childPartitionId.value() + 1, range, parents);
                        }
                        alterData->TotalGroupCount += 2;
                        ++activePartitionCount;

                        return {};
                    };

                    // start splitting
                    while(!partitionsToSplit.IsEmpty()) {
                        auto splittedPartition = partitionsToSplit.ExtractOne();
                        auto keyRange = splittedPartition->KeyRange;
                        if (!keyRange) {
                            // if there is only one partition then it may not have a key range
                            if (topic->Partitions.size() == 1) {
                                keyRange.ConstructInPlace();
                            } else {
                                continue;
                            }
                        }

                        auto res = SplitPartition(*keyRange, splittedPartition->PqId, alterData->PartitionsToAdd);
                        if (!res) {
                            errStr = TStringBuilder() << "Split error: " << res.error();
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                    }

                    if (alterData->PartitionsToAdd.empty()) {
                        errStr = TStringBuilder() << "Split error: iteration produced zero new partitions";
                        result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                        return result;
                    }

                    // repeat splitting
                    size_t startIdx = 0;
                    while (requestedMinPartitionCount > activePartitionCount) {
                        TVector<NKikimr::NSchemeShard::TTopicInfo::TPartitionToAdd> partitionsToAdd;
                        auto endIdx = alterData->PartitionsToAdd.size();
                        for (size_t i = startIdx; i < endIdx; ++i) {
                            const auto& partition = alterData->PartitionsToAdd[i];
                            if (!partition.KeyRange) {
                                errStr = TStringBuilder() << "Split error: unexpected";
                                result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                                return result;
                            }

                            auto res = SplitPartition(*partition.KeyRange, partition.PartitionId, partitionsToAdd);
                            if (!res) {
                                errStr = TStringBuilder() << "Split error: " << res.error();
                                result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                                return result;
                            }
                            if (requestedMinPartitionCount <= activePartitionCount) {
                                break;
                            }
                        }
                        if (partitionsToAdd.empty()) {
                            errStr = TStringBuilder() << "Split error: second iteration produced zero new partitions";
                            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                            return result;
                        }
                        startIdx = endIdx;
                        alterData->PartitionsToAdd.insert(alterData->PartitionsToAdd.end(), partitionsToAdd.begin(), partitionsToAdd.end());
                    }
                }
            }

            if (const auto seq = indexGenerator.ValidateAllocationSequence(); !seq.has_value()) {
                errStr = TStringBuilder() << "Split/Merge operation with prescribed partition ids: " << seq.error();
                result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
        }

        if (!splitMergeEnabled) {
            ui32 diff = alterData->TotalGroupCount - topic->TotalGroupCount;

            for (ui32 i = 0; i < diff; ++i) {
                alterData->PartitionsToAdd.emplace_back(topic->NextPartitionId + i, topic->TotalGroupCount + 1 + i);
            }

            if (diff > 0) {
                alterData->TotalGroupCount = topic->TotalGroupCount + diff;
            }
        }

        // Guard against a bug in id allocation. A new partition id must not already
        // belong to this topic, and must not be handed out twice in one alter.
        // In a correct run NextPartitionId stays ahead of stored ids, so this does not fire.
        absl::flat_hash_set<ui32> addedPartitionIds;
        addedPartitionIds.reserve(alterData->PartitionsToAdd.size());
        for (const auto& partition : alterData->PartitionsToAdd) {
            if (topic->Partitions.contains(partition.PartitionId) || !addedPartitionIds.insert(partition.PartitionId).second) {
                errStr = TStringBuilder() << "Partition already exists: " << partition.PartitionId;
                result->SetError(NKikimrScheme::StatusSchemeError, errStr);
                return result;
            }
        }

        ComputeAlterPartitionCounts(topic, alterData);

        if (!(0 < alterData->ActivePartitionCount && alterData->ActivePartitionCount <= alterData->TotalPartitionCount)) {
            errStr = TStringBuilder()
                     << "Invalid active partition count: " << alterData->ActivePartitionCount
                     << " vs total: " << alterData->TotalPartitionCount;
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        alterData->NextPartitionId = topic->NextPartitionId;
        for (const auto& p : alterData->PartitionsToAdd) {
            if (p.GroupId == 0 || p.GroupId > alterData->TotalGroupCount) {
                errStr = TStringBuilder()
                         << "Invalid partition group id " << p.GroupId << " vs " << topic->TotalGroupCount;
                result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }

            alterData->NextPartitionId = Max<ui32>(alterData->NextPartitionId, p.PartitionId + 1);
        }

        if (alterData->MaxPartsPerTablet < topic->MaxPartsPerTablet) {
            errStr =
                TStringBuilder() << "Invalid partition per tablet count specified: " << alterData->MaxPartsPerTablet
                                 << " vs " << topic->MaxPartsPerTablet << " (current)";
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        ui64 shardsToCreate = ui64(!topic->HasBalancer());
        if (alterData->ExpectedShardCount() > topic->ShardCount()) {
            shardsToCreate += alterData->ExpectedShardCount() - topic->ShardCount();
        }
        ui64 partitionsToCreate = alterData->PartitionsToAdd.size();

        const auto& partConfig = newTabletConfig.GetPartitionConfig();

        // The config may carry a value inherited unchanged from the stored
        // topic config (e.g. internal split/merge requests carry no
        // PQTabletConfig at all). Such a value may predate the cap (older
        // versions truncated the field to ui32); enforce the cap only when
        // the alter changes it.
        const ui64 writeSpeed = partConfig.GetWriteSpeedInBytesPerSecond();
        const bool writeSpeedChanged = writeSpeed != tabletConfig.GetPartitionConfig().GetWriteSpeedInBytesPerSecond();
        if (writeSpeedChanged && writeSpeed > TSchemeShard::MaxPQWriteSpeedPerPartition) {
            errStr = TStringBuilder() << "Invalid write speed"
                << ": specified: " << writeSpeed << "bps"
                << ", max: " << TSchemeShard::MaxPQWriteSpeedPerPartition << "bps";
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        const auto& stats = topic->Stats;
        const auto topicActivePartitionCount = CountTopicActivePartitions(topic);
        const PQGroupReserve reserve(newTabletConfig, alterData->ActivePartitionCount);
        const PQGroupReserve reserveForCheckLimit(newTabletConfig, alterData->ActivePartitionCount + involvedPartitions.size());
        const PQGroupReserve oldReserve(tabletConfig, topicActivePartitionCount);
        const PQGroupReserve oldReserveForCheckLimit(tabletConfig, topicActivePartitionCount, stats.DataSize);

        const ui64 storageToReserve = reserveForCheckLimit.Storage > oldReserveForCheckLimit.Storage ? reserveForCheckLimit.Storage - oldReserveForCheckLimit.Storage : 0;

        {
            TPath::TChecker checks = path.Check();
            checks
                .ShardsLimit(shardsToCreate)
                .PathShardsLimit(shardsToCreate)
                .PQPartitionsLimit(partitionsToCreate)
                .PQReservedStorageLimit(storageToReserve);

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        // This profile id is only used for pq read balancer tablet when
        // explicit channel profiles are specified. Read balancer tablet is
        // a tablet with local db which doesn't use extra channels in any way.
        const ui32 tabletProfileId = 0;
        TChannelsBindings tabletChannelsBinding;
        if (!context.SS->ResolvePqChannels(tabletProfileId, path.GetPathIdForDomain(), tabletChannelsBinding)) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Unable to construct channel binding for PQ with the storage pool");
            return result;
        }

        // This channel bindings are for PersQueue shards. They either use
        // explicit channel profiles, or reuse channel profile above.
        TChannelsBindings pqChannelsBinding;
        if (partConfig.ExplicitChannelProfilesSize() > 0) {
            // N.B. no validation necessary at this step
            const auto& ecps = partConfig.GetExplicitChannelProfiles();

            TVector<TStringBuf> partitionPoolKinds;
            partitionPoolKinds.reserve(ecps.size());
            for (const auto& ecp : ecps) {
                partitionPoolKinds.push_back(ecp.GetPoolKind());
            }

            const auto resolved = context.SS->ResolveChannelsByPoolKinds(
                partitionPoolKinds,
                path.GetPathIdForDomain(),
                pqChannelsBinding);
            if (!resolved) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, "Unable to construct channel binding for PersQueue with the storage pool");
                return result;
            }

            context.SS->SetPqChannelsParams(ecps, pqChannelsBinding);
        } else {
            pqChannelsBinding = tabletChannelsBinding;
        }

        topic->PrepareAlter(alterData);
        const TTxState& txState = PrepareChanges(OperationId, path, topic, shardsToCreate, tabletChannelsBinding,
                pqChannelsBinding, context, tabletConfig, newTabletConfig);

        // Activate main tx state machine
        context.OnComplete.ActivateTx(OperationId);
        context.SS->ClearDescribePathCaches(path.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, path.Base()->PathId);

        path.DomainInfo()->AddInternalShards(txState, context.SS);
        path.DomainInfo()->IncPQPartitionsInside(partitionsToCreate);
        path.DomainInfo()->UpdatePQReservedStorage(oldReserve.Storage, reserve.Storage);
        path.Base()->IncShardsInside(shardsToCreate);

        context.SS->TabletCounters->Simple()[COUNTER_STREAM_RESERVED_THROUGHPUT].Add(reserve.Throughput);
        context.SS->TabletCounters->Simple()[COUNTER_STREAM_RESERVED_THROUGHPUT].Sub(oldReserve.Throughput);

        context.SS->TabletCounters->Simple()[COUNTER_STREAM_RESERVED_STORAGE].Add(reserve.Storage);
        context.SS->TabletCounters->Simple()[COUNTER_STREAM_RESERVED_STORAGE].Sub(oldReserve.Storage);

        context.SS->TabletCounters->Simple()[COUNTER_STREAM_SHARDS_COUNT].Add(partitionsToCreate);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TAlterPQ");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TAlterPQ AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

// Compare effective configs after ParseParams has preserved SchemeShard-owned fields.
// Dropping the replication consumers from both sides leaves every client-visible topic
// setting and ordinary consumer protected, including mixed consumer/config alters.
bool IsReplicationConsumerOnlyAlter(
        NKikimrPQ::TPQTabletConfig oldConfig,
        NKikimrPQ::TPQTabletConfig newConfig,
        const TTopicInfo& topic,
        const TTopicInfo& alterData,
        const NKikimrSchemeOp::TPersQueueGroupDescription& alter)
{
    // An absent MetricsLevel uses default metrics, while an explicit zero disables them.
    // EQUIVALENT below ignores this presence difference.
    if (oldConfig.HasMetricsLevel() != newConfig.HasMetricsLevel()) {
        return false;
    }

    if ((alterData.TotalGroupCount && alterData.TotalGroupCount != topic.TotalGroupCount)
        || (alterData.MaxPartsPerTablet && alterData.MaxPartsPerTablet != topic.MaxPartsPerTablet)
        || !alterData.PartitionsToAdd.empty() || !alterData.PartitionsToDelete.empty()
        || !alterData.KeyRangesToChange.empty()
        || alter.SplitSize() || alter.MergeSize() || alter.RootPartitionBoundariesSize()
        || alter.PartitionsToAddSize() || alter.PartitionsToDeleteSize())
    {
        return false;
    }

    bool hasReplicationConsumer = false;
    auto normalize = [&](NKikimrPQ::TPQTabletConfig& config) {
        NPQ::Migrate(config);
        THashSet<TString> replicationConsumers;
        auto* consumers = config.MutableConsumers();
        for (int i = consumers->size() - 1; i >= 0; --i) {
            if (consumers->Get(i).GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION) {
                replicationConsumers.insert(consumers->Get(i).GetName());
                consumers->DeleteSubrange(i, 1);
                hasReplicationConsumer = true;
            }
        }
        // Older configs may omit the service type, which the public API fills on alter.
        for (auto& consumer : *consumers) {
            if (!consumer.HasServiceType()) {
                consumer.SetServiceType(AppData()->PQConfig.GetDefaultClientServiceType().GetName());
            }
        }
        auto* quotas = config.MutablePartitionConfig()->MutableReadQuota();
        for (int i = quotas->size() - 1; i >= 0; --i) {
            const auto& quota = quotas->Get(i);
            const auto& clientId = quota.GetClientId();
            // Empty or zero limits use the defaults, just like an absent quota entry.
            const bool usesDefaultLimits = !quota.GetSpeedInBytesPerSecond() && !quota.GetBurstSize()
                && !quota.GetSpeedInMessagesPerSecond() && !quota.GetBurstSizeInMessages();
            // This ID protects a topic setting, even if a replication consumer has the same name.
            if (usesDefaultLimits
                || (clientId != NPQ::CLIENTID_WITHOUT_CONSUMER && replicationConsumers.contains(clientId)))
            {
                quotas->DeleteSubrange(i, 1);
            }
        }
        // These are populated by SchemeShard, not by the consumer alter.
        config.ClearPartitionIds();
        config.ClearPartitions();
        config.ClearVersion();
    };
    normalize(oldConfig);
    normalize(newConfig);
    google::protobuf::util::MessageDifferencer differencer;
    differencer.set_message_field_comparison(google::protobuf::util::MessageDifferencer::EQUIVALENT);
    const auto* readQuotaField = NKikimrPQ::TPartitionConfig::descriptor()->FindFieldByName("ReadQuota");
    const auto* clientIdField = NKikimrPQ::TPartitionConfig::TReadQuota::descriptor()->FindFieldByName("ClientId");
    Y_ABORT_UNLESS(readQuotaField, "Missing NKikimrPQ.TPartitionConfig.ReadQuota field descriptor");
    Y_ABORT_UNLESS(clientIdField, "Missing NKikimrPQ.TPartitionConfig.TReadQuota.ClientId field descriptor");
    differencer.TreatAsMap(readQuotaField, clientIdField);
    return hasReplicationConsumer && differencer.Compare(oldConfig, newConfig);
}

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateAlterPQ(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterPQ>(id, tx);
}

ISubOperation::TPtr CreateAlterPQ(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TAlterPQ>(id, state);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
