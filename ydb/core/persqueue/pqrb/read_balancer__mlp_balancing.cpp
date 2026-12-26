#include "read_balancer__mlp_balancing.h"
#include "read_balancer_log.h"

#include <ydb/core/base/appdata.h>

#include <util/generic/ymath.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PERSQUEUE_READ_BALANCER

namespace NKikimr::NPQ::NBalancing {

namespace {

ui64 ReceiveAttemptExpiryToSeconds(TInstant expiry) {
    return CeilDiv<ui64>(expiry.MicroSeconds(), 1'000'000ULL);
}

TMLPReadLoad MakeReadLoad(const NKikimrPQ::TEvMLPConsumerStatus& record) {
    if (record.HasReadyMessageCount()) {
        return {
            .ReadyMessages = record.GetReadyMessageCount(),
            .WaitingRequests = record.GetWaitingReadRequestCount(),
            .DelayedMessages = record.GetDelayedMessageCount(),
        };
    }

    // The partition is served by a previous version.
    const ui64 unavailable = record.GetDelayedMessageCount() + record.GetLockedMessageCount();
    return {
        .ReadyMessages = record.GetMessageCount() > unavailable ? record.GetMessageCount() - unavailable : 0,
        .DelayedMessages = record.GetDelayedMessageCount(),
    };
}

} // namespace

TMLPConsumer::TMLPConsumer(TMLPBalancer& balancer, const TString& consumerName)
    : TLogPrefix(NKikimrServices::PERSQUEUE_READ_BALANCER)
    , Balancer(balancer)
    , ConsumerName(consumerName) {
}

TDuration TMLPConsumer::GetReceiveAttemptIdPeriod() const {
    if (const auto* consumerConfig = NPQ::GetConsumer(GetConfig(), ConsumerName)) {
        return TDuration::MilliSeconds(consumerConfig->GetReadRequestAttemptIdPeriodMs());
    }
    return TDuration::MilliSeconds(NKikimrPQ::TPQTabletConfig::TConsumer().GetReadRequestAttemptIdPeriodMs());
}

TReceiveAttemptPartitionDelete TMLPConsumer::MakeDeleteKey(const TString& receiveAttemptId) const {
    return TReceiveAttemptPartitionDelete{
        .Key = {
            .Consumer = ConsumerName,
            .ReceiveAttemptId = receiveAttemptId,
        },
    };
}

const NKikimrPQ::TPQTabletConfig& TMLPConsumer::GetConfig() const {
    return Balancer.GetConfig();
}

const TPartitionGraph& TMLPConsumer::GetPartitionGraph() const {
    return Balancer.GetPartitionGraph();
}

TStructuredMessage TMLPConsumer::LogPrefix() const {
    return YDB_LOG_CREATE_MESSAGE(
        Balancer.LogPrefix(),
        {"consumer", ConsumerName});
}

const TPartitionGraph::Node* TMLPConsumer::PickNextPartition(ui32 maxNumberOfMessages, TInstant now) {
    if (AppData()->FeatureFlags.GetEnableMLPLoadAwareReadBalancing()) {
        if (PartitionSelectorOutdated) {
            PartitionSelector.SetPartitions(PartitionsForBalancing);
            PartitionSelectorOutdated = false;
        }
        if (const auto partitionId = PartitionSelector.Select(maxNumberOfMessages, now)) {
            return GetPartitionGraph().GetPartition(*partitionId);
        }
    }

    if (PartitionsForBalancing.empty()) {
        const auto& activePartitions = Balancer.GetActivePartitions();
        if (activePartitions.empty()) {
            return nullptr;
        }
        auto partitionId = PartitionIterator++ % activePartitions.size();
        return GetPartitionGraph().GetPartition(activePartitions[partitionId]);
    }

    auto partitionId = PartitionIterator++ % PartitionsForBalancing.size();
    return GetPartitionGraph().GetPartition(PartitionsForBalancing[partitionId]);
}

TPrepareGetPartitionResponse TMLPConsumer::PrepareGetPartitionResponse(const TString& receiveAttemptId, ui32 maxNumberOfMessages, TInstant now) {
    TPrepareGetPartitionResponse result;

    if (!receiveAttemptId.empty()) {
        if (auto it = ReceiveAttemptPartitions.find(receiveAttemptId); it != ReceiveAttemptPartitions.end()) {
            if (it->second.Expiry > now) {
                if (const auto* node = GetPartitionGraph().GetPartition(it->second.PartitionId)) {
                    it->second.Expiry = now + GetReceiveAttemptIdPeriod();
                    result.Node = node;
                    result.PersistChanges.Upsert = TReceiveAttemptPartitionUpsert{
                        .Key = {
                            .Consumer = ConsumerName,
                            .ReceiveAttemptId = receiveAttemptId,
                        },
                        .PartitionId = node->Id,
                        .ExpirySeconds = ReceiveAttemptExpiryToSeconds(it->second.Expiry),
                    };
                    return result;
                }
            }
            result.PersistChanges.Deletes.push_back(MakeDeleteKey(receiveAttemptId));
            ReceiveAttemptPartitions.erase(it);
        }
    }

    result.Node = PickNextPartition(maxNumberOfMessages, now);
    if (!result.Node) {
        return result;
    }

    if (!receiveAttemptId.empty()) {
        const auto expiry = now + GetReceiveAttemptIdPeriod();
        ReceiveAttemptPartitions[receiveAttemptId] = {
            .PartitionId = result.Node->Id,
            .Expiry = expiry,
        };
        result.PersistChanges.Upsert = TReceiveAttemptPartitionUpsert{
            .Key = {
                .Consumer = ConsumerName,
                .ReceiveAttemptId = receiveAttemptId,
            },
            .PartitionId = result.Node->Id,
            .ExpirySeconds = ReceiveAttemptExpiryToSeconds(expiry),
        };
    }

    return result;
}

void TMLPConsumer::RestoreReceiveAttemptPartition(const TString& receiveAttemptId, ui32 partitionId, TInstant expiry) {
    ReceiveAttemptPartitions[receiveAttemptId] = {
        .PartitionId = partitionId,
        .Expiry = expiry,
    };
}

std::vector<TReceiveAttemptPartitionDelete> TMLPConsumer::CollectExpiredReceiveAttemptPartitions(TInstant now) {
    std::vector<TReceiveAttemptPartitionDelete> deletes;
    deletes.reserve(ReceiveAttemptPartitions.size());
    absl::erase_if(ReceiveAttemptPartitions, [&](const auto& entry) {
        if (entry.second.Expiry <= now) {
            deletes.push_back(MakeDeleteKey(entry.first));
            return true;
        }
        return false;
    });
    return deletes;
}

std::vector<TReceiveAttemptPartitionDelete> TMLPConsumer::ExtractReceiveAttemptPartitions() {
    std::vector<TReceiveAttemptPartitionDelete> deletes;
    deletes.reserve(ReceiveAttemptPartitions.size());
    for (const auto& [receiveAttemptId, _] : ReceiveAttemptPartitions) {
        deletes.push_back(MakeDeleteKey(receiveAttemptId));
    }
    ReceiveAttemptPartitions.clear();
    return deletes;
}

bool TMLPConsumer::SetUseForReading(
    ui32 partitionId,
    std::optional<bool> readingIsFinished,
    std::optional<bool> useForReading,
    const std::optional<TMetrics>& metrics,
    const std::optional<TMLPReadLoad>& load,
    ui32 generation,
    ui64 cookie
) {
    auto& status = Partitions[partitionId];

    if (status.Generation < generation || (status.Generation == generation && status.Cookie < cookie)) {
        auto result = false;

        if (readingIsFinished) {
            result |= status.ReadingIsFinished != *readingIsFinished;
            status.ReadingIsFinished = *readingIsFinished;
        }
        if (useForReading) {
            result |= status.UseForReading != *useForReading;
            status.UseForReading = *useForReading;
        }

        auto calc = [](ui64 aggregatedValue, ui64 currentValue, ui64 newValue) {
            auto v = aggregatedValue + newValue;
            return v > currentValue ? v - currentValue : 0;
        };

        if (metrics) {
            Metrics.Messages = calc(Metrics.Messages, status.Metrics.Messages, metrics->Messages);
            Metrics.DelayedMessages = calc(Metrics.DelayedMessages, status.Metrics.DelayedMessages, metrics->DelayedMessages);
            Metrics.LockedMessages = calc(Metrics.LockedMessages, status.Metrics.LockedMessages, metrics->LockedMessages);
            status.Metrics = *metrics;
        }

        if (load) {
            PartitionSelector.UpdateLoad(partitionId, *load, TAppData::TimeProvider->Now());
        }

        status.Generation = generation;
        status.Cookie = cookie;

        return result;
    }

    return false;
}

void TMLPConsumer::Rebuild() {
    PartitionsForBalancing.clear();

    size_t activePartitions = 0;
    size_t readyForReadingPartitions = 0;
    for (const auto& [partitionId, status] : Partitions) {
        if (status.ReadingIsFinished) {
            continue;
        }
        activePartitions++;
        if (status.UseForReading) {
            readyForReadingPartitions++;
        }
    }

    PartitionsForBalancing.reserve(readyForReadingPartitions ? readyForReadingPartitions : activePartitions);
    for (const auto& [partitionId, status] : Partitions) {
        if (status.ReadingIsFinished) {
            continue;
        }
        if (!readyForReadingPartitions || status.UseForReading) {
            PartitionsForBalancing.push_back(partitionId);
        }
    }
    // The selector is updated by the next read request: rebuilds are frequent when the tablet starts,
    // and the selector is not used at all when the feature flag is disabled.
    PartitionSelectorOutdated = true;

    LOG_D("Rebuild partitions for balancing", {"partitionsForBalancing", JoinSeq(",", PartitionsForBalancing)});
}

const TMLPConsumer::TMetrics& TMLPConsumer::GetMetrics() const {
    return Metrics;
}

TMLPBalancer::TMLPBalancer(TPersQueueReadBalancer& topicActor)
    : TLogPrefix(NKikimrServices::PERSQUEUE_READ_BALANCER)
    , TopicActor(topicActor) {
}

TStructuredMessage TMLPBalancer::LogPrefix() const {
    return YDB_LOG_CREATE_MESSAGE(
        {"tabletId", TopicActor.TabletID()},
        {"topic", TopicActor.Topic});
}

TPrepareGetPartitionResponse TMLPBalancer::PrepareGetPartitionResponse(
    const TString& consumerName,
    const TString& receiveAttemptId,
    ui32 maxNumberOfMessages,
    TInstant now
) {
    TPrepareGetPartitionResponse result;

    auto* consumerConfig = NPQ::GetConsumer(GetConfig(), consumerName);
    if (!consumerConfig) {
        LOG_D("Consumer does not exist", {"consumerName", consumerName});
        result.IsError = true;
        result.ErrorStatus = Ydb::StatusIds::SCHEME_ERROR;
        result.ErrorMessage = TStringBuilder() << "Consumer '" << consumerName << "' does not exist";
        return result;
    }

    if (consumerConfig->GetType() != NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP) {
        LOG_D("Consumer is not MLP consumer", {"consumerName", consumerName});
        result.IsError = true;
        result.ErrorStatus = Ydb::StatusIds::SCHEME_ERROR;
        result.ErrorMessage = TStringBuilder() << "Consumer '" << consumerName << "' is not MLP consumer";
        return result;
    }

    auto [it, newConsumer] = Consumers.try_emplace(consumerName, *this, consumerName);
    auto& consumer = it->second;
    if (newConsumer) {
        consumer.Rebuild();
    }

    result = consumer.PrepareGetPartitionResponse(receiveAttemptId, maxNumberOfMessages, now);
    if (!result.IsError && !result.Node) {
        result.IsError = true;
        result.ErrorStatus = Ydb::StatusIds::SCHEME_ERROR;
        result.ErrorMessage = "No partitions for balancing";
    }

    return result;
}

void TMLPBalancer::RestoreReceiveAttemptPartition(
    const TString& consumerName,
    const TString& receiveAttemptId,
    ui32 partitionId,
    TInstant expiry
) {
    auto [it, newConsumer] = Consumers.try_emplace(consumerName, *this, consumerName);
    if (newConsumer) {
        it->second.Rebuild();
    }
    it->second.RestoreReceiveAttemptPartition(receiveAttemptId, partitionId, expiry);
}

std::vector<TReceiveAttemptPartitionDelete> TMLPBalancer::CollectExpiredReceiveAttemptPartitions(TInstant now) {
    std::vector<TReceiveAttemptPartitionDelete> deletes;
    for (auto& [_, consumer] : Consumers) {
        auto consumerDeletes = consumer.CollectExpiredReceiveAttemptPartitions(now);
        deletes.insert(deletes.end(), std::make_move_iterator(consumerDeletes.begin()), std::make_move_iterator(consumerDeletes.end()));
    }
    return deletes;
}

void TMLPBalancer::Handle(TEvPQ::TEvMLPGetRuntimeAttributesRequest::TPtr& ev) {
    const auto& consumerName = ev->Get()->GetConsumer();

    const auto* consumerConfig = NPQ::GetConsumer(GetConfig(), consumerName);
    if (!consumerConfig) {
        LOG_D("Consumer does not exist", {"consumerName", consumerName});
        TopicActor.Send(ev->Sender, new TEvPQ::TEvMLPErrorResponse(Ydb::StatusIds::SCHEME_ERROR,
            TStringBuilder() << "Consumer '" << consumerName << "' does not exist"), 0, ev->Cookie);
        return;
    }

    if (consumerConfig->GetType() != NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP) {
        LOG_D("Consumer is not MLP consumer", {"consumerName", consumerName});
        TopicActor.Send(ev->Sender, new TEvPQ::TEvMLPErrorResponse(Ydb::StatusIds::SCHEME_ERROR,
            TStringBuilder() << "Consumer '" << consumerName << "' is not MLP consumer"), 0, ev->Cookie);
        return;
    }

    auto it = Consumers.find(consumerName);
    if (it == Consumers.end()) {
        LOG_D("Consumer is not initialized", {"consumerName", consumerName});
        TopicActor.Send(ev->Sender, new TEvPQ::TEvMLPGetRuntimeAttributesResponse(0, 0, 0), 0, ev->Cookie);
        return;
    }

    const auto& consumer = it->second;
    const auto& metrics = consumer.GetMetrics();

    auto response = std::make_unique<TEvPQ::TEvMLPGetRuntimeAttributesResponse>(
        metrics.Messages,
        metrics.DelayedMessages,
        metrics.LockedMessages
    );
    TopicActor.Send(ev->Sender, std::move(response), 0, ev->Cookie);
}

void TMLPBalancer::Handle(TEvPersQueue::TEvStatusResponse::TPtr& ev, const TActorContext&) {
    LOG_D("Handle TEvPersQueue::TEvStatusResponse", {"ev", ev->Get()->Record.ShortDebugString()});

    absl::flat_hash_map<TString, bool> mlpConsumers;
    for (const auto& consumer : GetConfig().GetConsumers()) {
        if (consumer.GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP) {
            mlpConsumers[consumer.GetName()] = false;
        }
    }

    auto& record = ev->Get()->Record;
    for (const auto& partitionResult : record.GetPartResult()) {
        const auto partitionId = partitionResult.GetPartition();
        const auto generation = partitionResult.GetGeneration();
        const auto cookie = partitionResult.GetCookie();

        for (const auto& consumerResult : partitionResult.GetConsumerResult()) {
            const auto& consumerName = consumerResult.GetConsumer();

            auto mit = mlpConsumers.find(consumerName);
            if (mit != std::end(mlpConsumers)) {
                auto [it, inserted] = Consumers.try_emplace(consumerName, *this, consumerName);
                auto& consumer = it->second;

                auto readingIsFinished = consumerResult.GetReadingFinished();
                auto useForReading = consumerResult.GetUseForReading();

                TMLPConsumer::TMetrics metrics{
                    .Messages = consumerResult.GetMLPMessageCount(),
                    .DelayedMessages = consumerResult.GetMLPDelayedMessageCount(),
                    .LockedMessages = consumerResult.GetMLPLockedMessageCount(),
                };
                mit->second |= consumer.SetUseForReading(partitionId, readingIsFinished, useForReading, metrics, std::nullopt, generation, cookie) || inserted;
            }
        }
    }

    for (auto& [consumerName, changed] : mlpConsumers) {
        if (changed) {
            Consumers.at(consumerName).Rebuild();
        }
    }
}

void TMLPBalancer::Handle(TEvPQ::TEvReadingPartitionStatusRequest::TPtr& ev, const TActorContext&) {
    auto& record = ev->Get()->Record;
    LOG_D("Handle TEvPQ::TEvReadingPartitionStatusRequest", {"ev", record.ShortDebugString()});
    SetUseForReading(record.GetConsumer(),
                     record.GetPartitionId(),
                     true, // reading is finished
                     std::nullopt, // use for reading
                     TMLPConsumer::TMetrics{
                        .Messages = record.GetMessageCount(),
                        .DelayedMessages = record.GetDelayedMessageCount(),
                        .LockedMessages = record.GetLockedMessageCount(),
                     },
                     std::nullopt, // read load
                     record.GetGeneration(),
                     record.GetCookie());
}

void TMLPBalancer::Handle(TEvPQ::TEvMLPConsumerStatus::TPtr& ev) {
    auto& record = ev->Get()->Record;
    LOG_D("Handle TEvPQ::TEvMLPConsumerStatus", {"ev", record.ShortDebugString()});
    SetUseForReading(record.GetConsumer(),
                     record.GetPartitionId(),
                     std::nullopt, // reading is finished
                     record.GetUseForReading(), // use for reading
                     TMLPConsumer::TMetrics{
                        .Messages = record.GetMessageCount(),
                        .DelayedMessages = record.GetDelayedMessageCount(),
                        .LockedMessages = record.GetLockedMessageCount(),
                     },
                     MakeReadLoad(record),
                     record.GetGeneration(),
                     record.GetCookie());
}

std::vector<TReceiveAttemptPartitionDelete> TMLPBalancer::UpdateConfig(const std::vector<ui32>& addedPartitions) {
    absl::flat_hash_set<TString> mlpConsumers;
    for (const auto& consumer : GetConfig().GetConsumers()) {
        if (consumer.GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP) {
            mlpConsumers.insert(consumer.GetName());
        }
    }

    std::vector<TReceiveAttemptPartitionDelete> deletes;
    for (auto it = Consumers.begin(); it != Consumers.end();) {
        auto& [consumerName, consumer] = *it;
        it++;

        if (mlpConsumers.contains(consumerName)) {
            for (const auto& partitionId : addedPartitions) {
                consumer.SetUseForReading(partitionId, false, false, std::nullopt, std::nullopt, 0, 0);
            }
            if (!addedPartitions.empty()) {
                consumer.Rebuild();
            }
        } else {
            auto consumerDeletes = consumer.ExtractReceiveAttemptPartitions();
            deletes.insert(deletes.end(), std::make_move_iterator(consumerDeletes.begin()), std::make_move_iterator(consumerDeletes.end()));
            Consumers.erase(consumerName);
        }
    }

    for (const auto& consumerName : mlpConsumers) {
        auto [it, inserted] = Consumers.try_emplace(consumerName, *this, consumerName);
        if (inserted) {
            it->second.Rebuild();
        }
    }

    return deletes;
}

void TMLPBalancer::SetUseForReading(const TString& consumerName,
                                    ui32 partitionId,
                                    std::optional<bool> readingIsFinished,
                                    std::optional<bool> useForReading,
                                    const std::optional<TMLPConsumer::TMetrics>& metrics,
                                    const std::optional<TMLPReadLoad>& load,
                                    ui32 generation,
                                    ui64 cookie) {
    auto* consumerConfig = NPQ::GetConsumer(GetConfig(), consumerName);
    if (!consumerConfig) {
        LOG_D("Consumer does not exist", {"consumerName", consumerName});
        return;
    }

    if (consumerConfig->GetType() != NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP) {
        LOG_D("Consumer is not MLP consumer", {"consumerName", consumerName});
        return;
    }

    auto [it, _] = Consumers.try_emplace(consumerName, *this, consumerName);
    auto& consumer = it->second;

    if (consumer.SetUseForReading(partitionId, readingIsFinished, useForReading, metrics, load, generation, cookie)) {
        consumer.Rebuild();
    }
}

const NKikimrPQ::TPQTabletConfig& TMLPBalancer::GetConfig() const {
    return TopicActor.TabletConfig;
}

const TPartitionGraph& TMLPBalancer::GetPartitionGraph() const {
    return TopicActor.PartitionGraph;
}

const std::vector<ui32>& TMLPBalancer::GetActivePartitions() const {
    return TopicActor.ActivePartitions;
}

} // namespace NKikimr::NPQ::NBalancing
