#include "domain_info.h"
#include "hive.h"
#include "hive_impl.h"
#include "leader_tablet_info.h"

#include <ydb/core/util/tuples.h>

namespace NKikimr {
namespace NHive {

bool TReassignOperation::FilterChannels(const TTabletStorageInfo& storage) {
    if (!SourceGroupId && !SourceStoragePool) {
        return true;
    }
    TVector<ui32> channels;
    TVector<ui32> groups;
    for (size_t i = 0; i < TabletChannels.size(); ++i) {
        const auto channelId = TabletChannels[i];
        const auto channel = FindIf(storage.Channels, [channelId](const auto& channel) {
            return channel.Channel == channelId;
        });
        if (channel == storage.Channels.end()) {
            continue;
        }
        if (SourceStoragePool && channel->StoragePool != SourceStoragePool) {
            continue;
        }
        const auto* latest = channel->LatestEntry();
        if (!latest || (SourceGroupId && latest->GroupID != SourceGroupId)) {
            continue;
        }
        channels.push_back(channelId);
        if (!ForcedGroups.empty()) {
            groups.push_back(ForcedGroups[i]);
        }
    }
    TabletChannels = std::move(channels);
    ForcedGroups = std::move(groups);
    return !TabletChannels.empty();
}

TString ETabletStateName(ETabletState value) {
    switch (value) {
    case ETabletState::Unknown: return "Unknown";
    case ETabletState::GroupAssignment: return "GroupAssignment";
    case ETabletState::StoppingInGroupAssignment: return "StoppingInGroupAssignment";
    case ETabletState::Stopping: return "Stopping";
    case ETabletState::Stopped: return "Stopped";
    case ETabletState::ReadyToWork: return "ReadyToWork";
    case ETabletState::BlockStorage: return "BlockStorage";
    case ETabletState::Deleting: return "Deleting";
    default: return Sprintf("%d", static_cast<int>(value));
    }
}

TString EFollowerStrategyName(EFollowerStrategy value) {
    switch (value) {
        case EFollowerStrategy::Unknown: return "Unknown";
        case EFollowerStrategy::Backup: return "Backup";
        case EFollowerStrategy::Read: return "Read";
        default: return Sprintf("%d", static_cast<int>(value));
    }
}

TString EBalancerTypeName(EBalancerType value) {
    switch (value) {
        case EBalancerType::Scatter: return "Scatter";
        case EBalancerType::ScatterCounter: return "Counter";
        case EBalancerType::ScatterCPU: return "CPU";
        case EBalancerType::ScatterMemory: return "Memory";
        case EBalancerType::ScatterNetwork: return "Network";
        case EBalancerType::Emergency: return "Emergency";
        case EBalancerType::SpreadNeighbours: return "Spread";
        case EBalancerType::Manual: return "Manual";
        case EBalancerType::Storage: return "Storage";
        case EBalancerType::ScatterNamed: return "Named";
        case EBalancerType::ScatterDataCenter: return "DataCenter";
    }
}

TString EBalancerSuppressReasonName(EBalancerSuppressReason value) {
    switch (value) {
        case EBalancerSuppressReason::PreviousRunNoMovements: return "previous run of this type made no movements";
        case EBalancerSuppressReason::AnotherBalancerRunning: return "another balancer is running";
        case EBalancerSuppressReason::SubActorActivity: return "sub-actor activity";
    }
    return Sprintf("%d", static_cast<int>(value));
}

TString EResourceToBalanceName(EResourceToBalance value) {
    switch (value) {
        case EResourceToBalance::ComputeResources: return "ComputeResources";
        case EResourceToBalance::Counter: return "Counter";
        case EResourceToBalance::CPU: return "CPU";
        case EResourceToBalance::Memory: return "Memory";
        case EResourceToBalance::Network: return "Network";
    }
    return Sprintf("%d", static_cast<int>(value));
}

EResourceToBalance ToResourceToBalance(NMetrics::EResource resource) {
    switch (resource) {
        case NMetrics::EResource::CPU: return EResourceToBalance::CPU;
        case NMetrics::EResource::Memory: return EResourceToBalance::Memory;
        case NMetrics::EResource::Network: return EResourceToBalance::Network;
        case NMetrics::EResource::Counter: return EResourceToBalance::Counter;
    }
}

TResourceNormalizedValues NormalizeRawValues(const TResourceRawValues& values, const TResourceRawValues& maximum) {
    return safe_div(values, maximum);
}

NMetrics::EResource GetDominantResourceType(const TResourceRawValues& values, const TResourceRawValues& maximum) {
    TResourceNormalizedValues normValues = NormalizeRawValues(values, maximum);
    return GetDominantResourceType(normValues);
}

NMetrics::EResource GetDominantResourceType(const TResourceNormalizedValues& normValues) {
    NMetrics::EResource dominant = NMetrics::EResource::Counter;
    auto value = std::get<NMetrics::EResource::Counter>(normValues);
    if (std::get<NMetrics::EResource::CPU>(normValues) > value) {
        dominant = NMetrics::EResource::CPU;
        value = std::get<NMetrics::EResource::CPU>(normValues);
    }
    if (std::get<NMetrics::EResource::Memory>(normValues) > value) {
        dominant = NMetrics::EResource::Memory;
        value = std::get<NMetrics::EResource::Memory>(normValues);
    }
    if (std::get<NMetrics::EResource::Network>(normValues) > value) {
        dominant = NMetrics::EResource::Network;
        value = std::get<NMetrics::EResource::Network>(normValues);
    }
    return dominant;
}

TNodeFilter::TNodeFilter(const THive& hive)
    : Hive(&hive)
{}

TArrayRef<const TSubDomainKey> TNodeFilter::GetEffectiveAllowedDomains() const {
    const auto* objectDomainInfo = Hive->FindDomain(ObjectDomain);

    if (!objectDomainInfo) {
        return {AllowedDomains.begin(), AllowedDomains.end()};
    }

    switch (objectDomainInfo->GetNodeSelectionPolicy()) {
        case ENodeSelectionPolicy::Default:
            return {AllowedDomains.begin(), AllowedDomains.end()};
        case ENodeSelectionPolicy::PreferObjectDomain:
            return {&ObjectDomain, 1};
    }
}

bool TNodeFilter::IsAllowedDataCenter(TDataCenterId dc) const {
    const auto& dcs = AllowedDataCenters.GetDataCenter();
    if (dcs.empty()) {
        return true;
    }
    return std::find(dcs.begin(), dcs.end(), dc) != dcs.end();
}

bool TNodeFilter::IsAllowedPile(TBridgePileId pile) const {
    if (BackupPileId) {
        const auto* pileInfo = Hive->FindBackupPile(BackupPileId, BackupPileAddedGeneration);
        return pile == BackupPileId && pileInfo && NBridge::PileStateTraits(pileInfo->State).AllowsConnection;
    }
    if (MustBePrimaryPile && Hive->GetBridgeTabletPlacement() == NKikimrConfig::THiveConfig::PRIMARY_PILE_ONLY) {
        return Hive->IsPrimaryPile(pile);
    }
    if (Hive->IsPrimaryPile(pile)) {
        return true; // the pile being promoted must be allowed even before it becomes synchronized
    }
    const auto* pileInfo = Hive->FindPile(pile);
    return pileInfo && pileInfo->State == NKikimrBridge::TClusterState::SYNCHRONIZED;
}

TMetrics& TMetrics::operator+=(const TMetrics& other) {
    CPU += other.CPU;
    Memory += other.Memory;
    Network += other.Network;
    Counter += other.Counter;
    Storage += other.Storage;
    StorageUser += other.StorageUser;
    ReadThroughput += other.ReadThroughput;
    WriteThroughput += other.WriteThroughput;
    ReadIops += other.ReadIops;
    WriteIops += other.WriteIops;
    NamedResources.Add(other.NamedResources);
    return *this;
}

void TMetrics::ToProto(NKikimrTabletBase::TMetrics* proto) const {
    if (CPU) {
        proto->SetCPU(CPU);
    }
    if (Memory) {
        proto->SetMemory(Memory);
    }
    if (Network) {
        proto->SetNetwork(Network);
    }
    if (Counter) {
        proto->SetCounter(Counter);
    }
    if (Storage) {
        proto->SetStorage(Storage);
    }
    if (StorageUser) {
        proto->SetStorageUser(StorageUser);
    }
    if (ReadThroughput) {
        proto->SetReadThroughput(ReadThroughput);
    }
    if (WriteThroughput) {
        proto->SetWriteThroughput(WriteThroughput);
    }
    if (ReadIops) {
        proto->SetReadIops(ReadIops);
    }
    if (WriteIops) {
        proto->SetWriteIops(WriteIops);
    }
    proto->MutableGroupReadThroughput()->Assign(GroupReadThroughput.begin(), GroupReadThroughput.end());
    proto->MutableGroupWriteThroughput()->Assign(GroupWriteThroughput.begin(), GroupWriteThroughput.end());
    proto->MutableGroupReadIops()->Assign(GroupReadIops.begin(), GroupReadIops.end());
    proto->MutableGroupWriteIops()->Assign(GroupWriteIops.begin(), GroupWriteIops.end());
    NamedResources.ToProto(proto->MutableNamedResources());
}

template <typename K, typename V>
std::unordered_map<V, K> MakeReverseMap(const std::unordered_map<K, V>& map) {
    std::unordered_map<V, K> result;
    for (const auto& [k, v] : map) {
        result.emplace(v, k);
    }
    return result;
}

const std::unordered_map<TTabletTypes::EType, TString> TABLET_TYPE_SHORT_NAMES = {{TTabletTypes::SchemeShard, "SS"},
                                                                                  {TTabletTypes::Hive, "H"},
                                                                                  {TTabletTypes::DataShard, "DS"},
                                                                                  {TTabletTypes::ColumnShard, "CS"},
                                                                                  {TTabletTypes::KeyValue, "KV"},
                                                                                  {TTabletTypes::PersQueue, "PQ"},
                                                                                  {TTabletTypes::PersQueueReadBalancer, "PQRB"},
                                                                                  {TTabletTypes::Dummy, "DY"},
                                                                                  {TTabletTypes::Coordinator, "C"},
                                                                                  {TTabletTypes::Mediator, "M"},
                                                                                  {TTabletTypes::BlockStoreVolume, "BV"},
                                                                                  {TTabletTypes::BlockStorePartition, "BP"},
                                                                                  {TTabletTypes::BlockStorePartition2, "BP2"},
                                                                                  {TTabletTypes::BlockStoreVolumeDirect, "DV"},
                                                                                  {TTabletTypes::BlockStorePartitionDirect, "DP"},
                                                                                  {TTabletTypes::Kesus, "K"},
                                                                                  {TTabletTypes::SysViewProcessor, "SV"},
                                                                                  {TTabletTypes::FileStore, "FS"},
                                                                                  {TTabletTypes::TestShard, "TS"},
                                                                                  {TTabletTypes::SequenceShard, "SQ"},
                                                                                  {TTabletTypes::ReplicationController, "RC"},
                                                                                  {TTabletTypes::BlobDepot, "BD"},
                                                                                  {TTabletTypes::StatisticsAggregator, "SA"},
                                                                                  {TTabletTypes::GraphShard, "GS"},
                                                                                  {TTabletTypes::NodeBroker, "NB"},
                                                                                  {TTabletTypes::BlockStoreDiskRegistry, "BDR"},
                                                                                  {TTabletTypes::BackupController, "BCT"},
                                                                                  {TTabletTypes::WasmCompileController, "WCC"},
                                                                                 };

const std::unordered_map<TString, TTabletTypes::EType> TABLET_TYPE_BY_SHORT_NAME = MakeReverseMap(TABLET_TYPE_SHORT_NAMES);

TFullTabletId ToFullTabletId(TTabletId tabletId) {
    return {tabletId, 0};
}

} // NHive
} // NKikimr
