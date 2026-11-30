#include "constants.h"
#include "utils.h"
#include "pqdata_transaction_compat.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <util/generic/algorithm.h>

#include <deque>

namespace NKikimr::NPQ {

bool IsDataReadOnlyClientOperation(const NKikimrPQ::TPartitionOperation& operation,
    const NKikimrPQ::TPQTabletConfig& config, bool asyncReplication)
{
    // Proposals may still use the legacy wire representation.
    auto canonical = operation;
    EnsureCanonical(canonical);
    if (HasTopicReadCommit(canonical)) {
        if (GetReadOnlyCheckCommitedToFinish(canonical)) {
            return false;
        }
        const auto* consumer = GetConsumer(config, GetReadConsumer(canonical));
        // Native CommitOffset/read-session commits use a distributed helper
        // after a split. ForceCommit distinguishes these from user transactions.
        return !GetReadForceCommit(canonical) || (!asyncReplication
            && (!consumer || consumer->GetType() != NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION));
    }
    return IsWriteTxOperation(canonical) || HasKafkaReadCommit(canonical);
}

ui64 TopicPartitionReserveSize(const NKikimrPQ::TPQTabletConfig& config) {
    if (!config.HasMeteringMode()) {
        // Only for federative and dedicated installations
        return 0;
    }
    if (NKikimrPQ::TPQTabletConfig::METERING_MODE_REQUEST_UNITS == config.GetMeteringMode()) {
        return 0;
    }
    if (config.GetPartitionConfig().HasStorageLimitBytes()) {
        return config.GetPartitionConfig().GetStorageLimitBytes();
    }
    return config.GetPartitionConfig().GetLifetimeSeconds() * config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond();
}

ui64 TopicPartitionReserveThroughput(const NKikimrPQ::TPQTabletConfig& config) {
    if (!config.HasMeteringMode()) {
        // Only for federative and dedicated installations
        return 0;
    }
    if (NKikimrPQ::TPQTabletConfig::METERING_MODE_REQUEST_UNITS == config.GetMeteringMode()) {
        return 0;
    }
    return config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond();
}

bool MirroringEnabled(const NKikimrPQ::TPQTabletConfig& config) {
    return config.GetPartitionConfig().HasMirrorFrom();
}

bool ReplicationEnabled(const NKikimrPQ::TPQTabletConfig& config) {
    return MirroringEnabled(config) && config.GetPartitionConfig().GetMirrorFrom().GetMirrorConsumerOffsets();
}

bool SplitMergeEnabled(const NKikimrPQ::TPQTabletConfig& config) {
    return config.has_partitionstrategy() && config.partitionstrategy().has_partitionstrategytype() && config.partitionstrategy().partitionstrategytype() != ::NKikimrPQ::TPQTabletConfig_TPartitionStrategyType::TPQTabletConfig_TPartitionStrategyType_DISABLED;
}

std::optional<TWriteModeError> GetWriteModeError(const NKikimrPQ::TPQTabletConfig& config) {
    switch (config.GetWriteMode()) {
        case NKikimrPQ::TPQTabletConfig::WRITE_AVAILABLE:
            return std::nullopt;
        case NKikimrPQ::TPQTabletConfig::WRITE_UNAVAILABLE:
            return TWriteModeError{
                .Code = NPersQueue::NErrorCode::ERROR,
                .Status = Ydb::StatusIds::UNAVAILABLE,
                .Reason = "Write to topic is temporarily disabled",
            };
        case NKikimrPQ::TPQTabletConfig::WRITE_PROHIBITED:
            return TWriteModeError{
                .Code = NPersQueue::NErrorCode::BAD_REQUEST,
                .Status = Ydb::StatusIds::BAD_REQUEST,
                .Reason = "Write to topic is prohibited",
            };
    }
    return std::nullopt;
}

size_t CountActivePartitions(const ::google::protobuf::RepeatedPtrField< ::NKikimrPQ::TPQTabletConfig_TPartition >& partitions) {
    return std::count_if(partitions.begin(), partitions.end(), [](const auto& p) {
        return p.GetStatus() == ::NKikimrPQ::ETopicPartitionStatus::Active;
    });
}

static constexpr ui64 PUT_UNIT_SIZE = 40960u; // 40Kb

ui64 PutUnitsSize(const ui64 size) {
    ui64 putUnitsCount = size / PUT_UNIT_SIZE;
    if (size % PUT_UNIT_SIZE != 0) {
        ++putUnitsCount;
    }
    return putUnitsCount;
}

bool IsImportantClient(const NKikimrPQ::TPQTabletConfig& config, const TString& consumerName) {
    for (const auto& i : config.GetPartitionConfig().GetImportantClientId_Deprecated()) {
        if (consumerName == i) {
            return true;
        }
    }

    return false;
}

void Migrate(NKikimrPQ::TPQTabletConfig& config) {
    // if ReadRules isn`t empty than it is old configuration format
    // when modify new format (add or alter a consumer) readRules is cleared
    if (config.ReadRules_DeprecatedSize()) {
        config.ClearConsumers();

        for(size_t i = 0; i < config.ReadRules_DeprecatedSize(); ++i) {
            auto* consumer = config.AddConsumers();

            consumer->SetName(config.GetReadRules_Deprecated(i));
            if (i < config.ReadFromTimestampsMs_DeprecatedSize()) {
                consumer->SetReadFromTimestampsMs(config.GetReadFromTimestampsMs_Deprecated(i));
            }
            if (i < config.ConsumerFormatVersions_DeprecatedSize()) {
                consumer->SetFormatVersion(config.GetConsumerFormatVersions_Deprecated(i));
            }
            if (i < config.ConsumerCodecs_DeprecatedSize()) {
                auto& src = config.GetConsumerCodecs_Deprecated(i);
                auto* dst = consumer->MutableCodec();
                dst->CopyFrom(src);
            }
            if (i < config.ReadRuleServiceTypes_DeprecatedSize()) {
                consumer->SetServiceType(config.GetReadRuleServiceTypes_Deprecated(i));
            }
            if (i < config.ReadRuleVersions_DeprecatedSize()) {
                consumer->SetVersion(config.GetReadRuleVersions_Deprecated(i));
            }
            if (i < config.ReadRuleGenerations_DeprecatedSize()) {
                consumer->SetGeneration(config.GetReadRuleGenerations_Deprecated(i));
            }
            consumer->SetImportant(IsImportantClient(config, consumer->GetName()));
        }
        config.ClearReadRules_Deprecated();
        config.ClearReadFromTimestampsMs_Deprecated();
        config.ClearConsumerFormatVersions_Deprecated();
        config.ClearConsumerCodecs_Deprecated();
        config.ClearReadRuleServiceTypes_Deprecated();
        config.ClearReadRuleVersions_Deprecated();
        config.ClearReadRuleGenerations_Deprecated();
        config.MutablePartitionConfig()->ClearImportantClientId_Deprecated();
    }

    if (!config.PartitionsSize()) {
        for (const auto partitionId : config.GetPartitionIds()) {
            config.AddPartitions()->SetPartitionId(partitionId);
        }
    }

    if (!config.AllPartitionsSize()) {
        for (const auto& partition : config.GetPartitions()) {
            config.AddAllPartitions()->CopyFrom(partition);
        }
    }

    if (config.GetEnableCompactification() && !HasConsumer(config, NPQ::CLIENTID_COMPACTION_CONSUMER)) {
        auto* consumer = config.AddConsumers();
        consumer->SetName(NPQ::CLIENTID_COMPACTION_CONSUMER);
        consumer->SetReadFromTimestampsMs(0);
        consumer->SetImportant(true);
    }
}

TString NormalizeDlqTopicPath(const TString& dlq, const TString& database) {
    if (dlq.empty() || dlq.StartsWith("sqs://")) {
        return dlq;
    }
    return NormalizePath(CanonizePath(database), CanonizePath(dlq));
}

bool HasConsumer(const NKikimrPQ::TPQTabletConfig& config, const TString& consumerName) {
    return AnyOf(config.GetConsumers(), [&](const auto& consumer) {
        return consumer.GetName() == consumerName;
    });
}

const NKikimrPQ::TPQTabletConfig::TConsumer* GetConsumer(const NKikimrPQ::TPQTabletConfig& config, const TString& consumerName) {
    return FindIfPtr(config.GetConsumers(), [&](const auto& consumer) {
        return consumer.GetName() == consumerName;
    });
}

NKikimrPQ::TPQTabletConfig::TConsumer* GetConsumer(NKikimrPQ::TPQTabletConfig& config, const TString& consumerName) {
    return FindIfPtr(*config.MutableConsumers(), [&](const auto& consumer) {
        return consumer.GetName() == consumerName;
    });
}

size_t ConsumerCount(const NKikimrPQ::TPQTabletConfig& config) {
    return config.ConsumersSize();
}

const NKikimrPQ::TPQTabletConfig::TPartition* GetPartitionConfig(const NKikimrPQ::TPQTabletConfig& config, const ui32 partitionId) {
    for(const auto& p : config.GetPartitions()) {
        if (partitionId == p.GetPartitionId()) {
            return &p;
        }
    }
    return nullptr;
}

const NKikimrPQ::TPartitionConfig::TReadQuota* GetReadQuota(const NKikimrPQ::TPQTabletConfig& config, const TString& clientId) {
    return FindIfPtr(config.GetPartitionConfig().GetReadQuota(), [&](const auto& quota) {
        return quota.GetClientId() == clientId;
    });
}

NKikimrPQ::TPartitionConfig::TReadQuota* GetOrAddReadQuota(NKikimrPQ::TPQTabletConfig& config, const TString& clientId) {
    auto* partConfig = config.MutablePartitionConfig();
    auto* quota = FindIfPtr(*partConfig->MutableReadQuota(), [&](const auto& quota) {
        return quota.GetClientId() == clientId;
    });
    if (quota) {
        return quota;
    }
    auto* newQuota = partConfig->AddReadQuota();
    newQuota->SetClientId(clientId);
    return newQuota;
}

void ClearReadQuotaExceptWithoutConsumer(NKikimrPQ::TPQTabletConfig& config) {
    EraseIf(*config.MutablePartitionConfig()->MutableReadQuota(), [&](const auto& quota) {
        return quota.GetClientId() != CLIENTID_WITHOUT_CONSUMER;
    });
}

TPartitionGraph::TPartitionGraph() {
}

TPartitionGraph::TPartitionGraph(std::unordered_map<ui32, Node>&& partitions) {
    Partitions = std::move(partitions);
}

const TPartitionGraph::Node* TPartitionGraph::GetPartition(ui32 id) const {
    auto it = Partitions.find(id);
    if (it == Partitions.end()) {
        return nullptr;
    }
    return &it->second;
}

std::set<ui32> TPartitionGraph::GetActiveChildren(ui32 id) const {
    const auto* p = GetPartition(id);
    if (!p) {
        return {};
    }

    std::deque<const Node*> queue;
    queue.push_back(p);

    std::set<ui32> result;
    while(!queue.empty()) {
        const auto* n = queue.front();
        queue.pop_front();

        if (n->DirectChildren.empty()) {
            result.emplace(n->Id);
        } else {
            queue.insert(queue.end(), n->DirectChildren.begin(), n->DirectChildren.end());
        }
    }

    return result;
}

void Travers0(std::deque<const TPartitionGraph::Node*>& queue, const std::function<bool (ui32 id)>& func) {
    while(!queue.empty()) {
        auto* node = queue.front();
        queue.pop_front();

        if (func(node->Id)) {
            queue.insert(queue.end(), node->DirectChildren.begin(), node->DirectChildren.end());
        }
    }
}

void TPartitionGraph::Travers(const std::function<bool (ui32 id)>& func) const {
    std::deque<const Node*> queue;

    for (auto& [id, n] : Partitions) {
        if (!n.IsRoot()) {
            continue;
        }

        if (!func(id)) {
            continue;
        }

        queue.insert(queue.end(), n.DirectChildren.begin(), n.DirectChildren.end());
    }

    Travers0(queue, func);
}

void TPartitionGraph::Travers(ui32 id, const std::function<bool (ui32 id)>& func, bool includeSelf) const {
    auto* n = GetPartition(id);
    if (!n) {
        return;
    }

    if (includeSelf && !func(id)) {
        return;
    }

    std::deque<const Node*> queue;
    queue.insert(queue.end(), n->DirectChildren.begin(), n->DirectChildren.end());

    Travers0(queue, func);
}

bool TPartitionGraph::Empty() const {
    return Partitions.empty();
}

TPartitionGraph::operator bool() const {
    return !Empty();
}

TString TPartitionGraph::DebugString() const {
    TStringBuilder sb;
    sb << "{";
    for (const auto& [k,_] : Partitions) {
        sb << k << ", ";
    }
    sb << "}";
    return sb;
}

std::vector<ui32> TPartitionGraph::GetRootPartitions() const {
    std::vector<ui32> rootPartitions;

    for (auto& [id, n] : Partitions) {
        if (n.IsRoot()) {
            rootPartitions.push_back(id);
        }
    }
    return rootPartitions;
}

template<typename TPartition>
inline int GetPartitionId(TPartition p) {
    return p.GetPartitionId();
}

template<>
inline int GetPartitionId(NKikimrPQ::TUpdateBalancerConfig::TPartition p) {
    return p.GetPartition();
}

template<typename TPartition, typename TCollection = ::google::protobuf::RepeatedPtrField<TPartition>>
std::unordered_map<ui32, TPartitionGraph::Node> BuildGraph(const TCollection& partitions) {
    std::unordered_map<ui32, TPartitionGraph::Node> result;

    if (0 == partitions.size()) {
        return result;
    }

    for (const auto& p : partitions) {
        result.emplace(GetPartitionId(p), TPartitionGraph::Node(GetPartitionId(p), p.GetTabletId(), p.GetKeyRange().GetFromBound(), p.GetKeyRange().GetToBound(), TInstant::Seconds(p.GetCreationTimestampSeconds())));
    }

    std::deque<TPartitionGraph::Node*> queue;

    auto findNode = [&](auto id) -> TPartitionGraph::Node* {
        auto it = result.find(static_cast<ui32>(id));
        return it == result.end() ? nullptr : &it->second;
    };

    for (const auto& p : partitions) {
        auto* node = findNode(GetPartitionId(p));
        if (!node) {
            continue;
        }

        node->DirectChildren.reserve(p.ChildPartitionIdsSize());
        for (auto id : p.GetChildPartitionIds()) {
            if (auto* child = findNode(id)) {
                node->DirectChildren.push_back(child);
            }
        }

        node->DirectParents.reserve(p.ParentPartitionIdsSize());
        for (auto id : p.GetParentPartitionIds()) {
            if (auto* parent = findNode(id)) {
                node->DirectParents.push_back(parent);
            }
        }

        if (p.GetParentPartitionIds().empty()) {
            queue.push_back(node);
        }
    }

    while (!queue.empty()) {
        auto* n = queue.front();
        queue.pop_front();

        bool allCompleted = true;
        for (auto* c : n->DirectParents) {
            if (c->AllParents.empty() && !c->DirectParents.empty()) {
                allCompleted = false;
                break;
            }
        }

        if (allCompleted) {
            for (auto* c : n->DirectParents) {
                n->AllParents.insert(c->AllParents.begin(), c->AllParents.end());
                n->AllParents.insert(c);
            }
            queue.insert(queue.end(), n->DirectChildren.begin(), n->DirectChildren.end());
        }
    }

    for (auto& [_, node] : result) {
        queue.push_back(&node);

        while (!queue.empty()) {
            auto* current = queue.front();
            queue.pop_front();

            for (auto* child : current->DirectChildren) {
                if (node.AllChildren.insert(child).second) {
                    queue.push_back(child);
                }
            }
        }
    }

    return result;
}

TPartitionGraph::Node::Node(ui32 id, ui64 tabletId, const TString& from, const TString& to, TInstant creationTime)
    : Id(id)
    , TabletId(tabletId)
    , From(from)
    , To(to)
    , CreationTime(creationTime)
{
}

bool TPartitionGraph::Node::IsRoot() const {
    return DirectParents.empty();
}

bool TPartitionGraph::Node::IsParent(ui32 partitionId) const {
    return AnyOf(DirectParents, [=](const auto& p) {
        return p->Id == partitionId;
    });
}

TPartitionGraph MakePartitionGraph(const NKikimrPQ::TPQTabletConfig& config) {
    return TPartitionGraph(BuildGraph<NKikimrPQ::TPQTabletConfig::TPartition>(config.GetAllPartitions()));
}

TPartitionGraph MakePartitionGraph(const NKikimrPQ::TUpdateBalancerConfig& config) {
    return TPartitionGraph(BuildGraph<NKikimrPQ::TUpdateBalancerConfig::TPartition>(config.GetPartitions()));
}

TPartitionGraph MakePartitionGraph(const NKikimrSchemeOp::TPersQueueGroupDescription& config) {
    return TPartitionGraph(BuildGraph<NKikimrSchemeOp::TPersQueueGroupDescription::TPartition>(config.GetPartitions()));
}

TPartitionGraph::TPtr MakeSharedPartitionGraph(const NKikimrPQ::TPQTabletConfig& config) {
    return std::make_shared<TPartitionGraph>(MakePartitionGraph(config));
}

TPartitionGraph::TPtr MakeSharedPartitionGraph(const NKikimrSchemeOp::TPersQueueGroupDescription& config) {
    return std::make_shared<TPartitionGraph>(MakePartitionGraph(config));
}

bool PreciseReadFromTimestampBehaviourEnabled(const NKikimr::TAppData& appData) {
    return appData.PQConfig.GetTopicsAreFirstClassCitizen() || appData.FeatureFlags.GetEnableSkipMessagesWithObsoleteTimestamp();
}

} // namespace NKikimr::NPQ
