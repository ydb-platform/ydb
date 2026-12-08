#pragma once

#include "transaction.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/producer.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/common.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/common_client/impl/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <google/protobuf/util/time_util.h>

#include <atomic>
#include <mutex>

namespace NYdb::inline Dev::NTopic {
class TWriteSession;
class TWriterMetrics;
class TWriterMetricsExecutor;

struct TOffsetsRange {
    ui64 Start;
    ui64 End;
};

struct TPartitionOffsets {
    ui64 PartitionId;
    std::vector<TOffsetsRange> Offsets;
};

struct TTopicOffsets {
    std::string Path;
    std::vector<TPartitionOffsets> Partitions;
};

struct TUpdateOffsetsInTransactionSettings : public TOperationRequestSettings<TUpdateOffsetsInTransactionSettings> {
    using TOperationRequestSettings<TUpdateOffsetsInTransactionSettings>::TOperationRequestSettings;
};

class TTopicClient::TImpl : public TClientImplCommon<TTopicClient::TImpl> {
public:
    // Constructor for main client.
    TImpl(std::shared_ptr<TGRpcConnectionsImpl> connections, const TTopicClientSettings& settings)
        : TClientImplCommon(std::move(connections), settings)
        , Settings(settings)
    {
    }

    static Ydb::Topic::CreateTopicRequest MakePropsCreateRequest(const std::string& path, const TCreateTopicSettings& settings) {
        Ydb::Topic::CreateTopicRequest request = MakeOperationRequest<Ydb::Topic::CreateTopicRequest>(settings);
        request.set_path(TStringType{path});
        settings.SerializeTo(request);
        return request;
    }

    TAsyncStatus CreateTopic(const std::string& path, const TCreateTopicSettings& settings) {
        auto request = MakePropsCreateRequest(path, settings);

        return RunSimple<Ydb::Topic::V1::TopicService, Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
            std::move(request),
            &Ydb::Topic::V1::TopicService::Stub::AsyncCreateTopic,
            TRpcRequestSettings::Make(settings));
    }


    static Ydb::Topic::AlterTopicRequest MakePropsAlterRequest(const std::string& path, const TAlterTopicSettings& settings) {
        Ydb::Topic::AlterTopicRequest request = MakeOperationRequest<Ydb::Topic::AlterTopicRequest>(settings);
        request.set_path(TStringType{path});

        if (settings.AlterPartitioningSettings_) {
            if (settings.AlterPartitioningSettings_->MinActivePartitions_) {
                request.mutable_alter_partitioning_settings()->set_set_min_active_partitions(*settings.AlterPartitioningSettings_->MinActivePartitions_);
            }
            if (settings.AlterPartitioningSettings_->MaxActivePartitions_) {
                request.mutable_alter_partitioning_settings()->set_set_max_active_partitions(*settings.AlterPartitioningSettings_->MaxActivePartitions_);
            }
            if (settings.AlterPartitioningSettings_->AutoPartitioningSettings_) {
                if (settings.AlterPartitioningSettings_->AutoPartitioningSettings_->Strategy_) {
                    request.mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->set_set_strategy(static_cast<Ydb::Topic::AutoPartitioningStrategy>(*settings.AlterPartitioningSettings_->AutoPartitioningSettings_->Strategy_));
                }
                if (settings.AlterPartitioningSettings_->AutoPartitioningSettings_->DownUtilizationPercent_) {
                    request.mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->mutable_set_partition_write_speed()->set_set_down_utilization_percent(*settings.AlterPartitioningSettings_->AutoPartitioningSettings_->DownUtilizationPercent_);
                }
                if (settings.AlterPartitioningSettings_->AutoPartitioningSettings_->UpUtilizationPercent_) {
                    request.mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->mutable_set_partition_write_speed()->set_set_up_utilization_percent(*settings.AlterPartitioningSettings_->AutoPartitioningSettings_->UpUtilizationPercent_);
                }
                if (settings.AlterPartitioningSettings_->AutoPartitioningSettings_->StabilizationWindow_) {
                    request.mutable_alter_partitioning_settings()->mutable_alter_auto_partitioning_settings()->mutable_set_partition_write_speed()->mutable_set_stabilization_window()->set_seconds(settings.AlterPartitioningSettings_->AutoPartitioningSettings_->StabilizationWindow_->Seconds());
                }
            }
        }
        if (settings.SetRetentionPeriod_) {
            request.mutable_set_retention_period()->set_seconds(settings.SetRetentionPeriod_->Seconds());
        }
        if (settings.SetContentBasedDeduplication_) {
            request.set_set_content_based_deduplication(*settings.SetContentBasedDeduplication_);
        }
        if (settings.SetSupportedCodecs_) {
            for (const auto& codec : *settings.SetSupportedCodecs_) {
                request.mutable_set_supported_codecs()->add_codecs((static_cast<Ydb::Topic::Codec>(codec)));
            }
        }
        if (settings.SetPartitionWriteSpeedBytesPerSecond_) {
            request.set_set_partition_write_speed_bytes_per_second(*settings.SetPartitionWriteSpeedBytesPerSecond_);
        }
        if (settings.SetPartitionWriteBurstBytes_) {
            request.set_set_partition_write_burst_bytes(*settings.SetPartitionWriteBurstBytes_);
        }
        if (settings.SetPartitionWriteSpeedMessagesPerSecond_) {
            request.set_set_partition_write_speed_messages_per_second(*settings.SetPartitionWriteSpeedMessagesPerSecond_);
        }
        if (settings.SetPartitionWriteBurstMessages_) {
            request.set_set_partition_write_burst_messages(*settings.SetPartitionWriteBurstMessages_);
        }
        if (settings.SetRetentionStorageMb_) {
            request.set_set_retention_storage_mb(*settings.SetRetentionStorageMb_);
        }
        if (settings.SetMeteringMode_) {
            request.set_set_metering_mode(TProtoAccessor::GetProto(*settings.SetMeteringMode_));
        }

        for (auto& pair : settings.AlterAttributes_) {
            (*request.mutable_alter_attributes())[pair.first] = pair.second;
        }

        for (const auto& consumer : settings.AddConsumers_) {
            consumer.SerializeTo(*request.add_add_consumers());
        }

        for (const auto& consumer : settings.DropConsumers_) {
            request.add_drop_consumers(TStringType{consumer});
        }

        for (const auto& consumer : settings.AlterConsumers_) {
            Ydb::Topic::AlterConsumer& consumerProto = *request.add_alter_consumers();
            consumer.SerializeTo(consumerProto);
        }

        if (auto level = std::get_if<EMetricsLevel>(&settings.MetricsLevel_)) {
            request.set_set_metrics_level(*level);
        } else if (auto reset = std::get_if<bool>(&settings.MetricsLevel_); *reset) {
            request.mutable_reset_metrics_level();
        }

        return request;
    }


    TAsyncStatus AlterTopic(const std::string& path, const TAlterTopicSettings& settings) {
        auto request = MakePropsAlterRequest(path, settings);

        return RunSimple<Ydb::Topic::V1::TopicService, Ydb::Topic::AlterTopicRequest, Ydb::Topic::AlterTopicResponse>(
            std::move(request),
            &Ydb::Topic::V1::TopicService::Stub::AsyncAlterTopic,
            TRpcRequestSettings::Make(settings));
    }


    TAsyncStatus DropTopic(const std::string& path, const TDropTopicSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Topic::DropTopicRequest>(settings);
        request.set_path(TStringType{path});

        return RunSimple<Ydb::Topic::V1::TopicService, Ydb::Topic::DropTopicRequest, Ydb::Topic::DropTopicResponse>(
            std::move(request),
            &Ydb::Topic::V1::TopicService::Stub::AsyncDropTopic,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncDescribeTopicResult DescribeTopic(const std::string& path, const TDescribeTopicSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Topic::DescribeTopicRequest>(settings);
        request.set_path(TStringType{path});

        if (settings.IncludeStats_) {
            request.set_include_stats(true);
        }

        if (settings.IncludeLocation_) {
            request.set_include_location(true);
        }

        auto promise = NThreading::NewPromise<TDescribeTopicResult>();

        auto extractor = [promise]
            (google::protobuf::Any* any, TPlainStatus status) mutable {
                Ydb::Topic::DescribeTopicResult result;
                if (any) {
                    any->UnpackTo(&result);
                }

                TDescribeTopicResult val(TStatus(std::move(status)), std::move(result));
                promise.SetValue(std::move(val));
            };

        Connections_->RunDeferred<Ydb::Topic::V1::TopicService, Ydb::Topic::DescribeTopicRequest, Ydb::Topic::DescribeTopicResponse>(
            std::move(request),
            extractor,
            &Ydb::Topic::V1::TopicService::Stub::AsyncDescribeTopic,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

    TAsyncDescribeConsumerResult DescribeConsumer(const std::string& path, const std::string& consumer, const TDescribeConsumerSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Topic::DescribeConsumerRequest>(settings);
        request.set_path(TStringType{path});
        request.set_consumer(TStringType{consumer});

        if (settings.IncludeStats_) {
            request.set_include_stats(true);
        }

        if (settings.IncludeLocation_) {
            request.set_include_location(true);
        }

        auto promise = NThreading::NewPromise<TDescribeConsumerResult>();

        auto extractor = [promise]
            (google::protobuf::Any* any, TPlainStatus status) mutable {
                Ydb::Topic::DescribeConsumerResult result;
                if (any) {
                    any->UnpackTo(&result);
                }

                TDescribeConsumerResult val(TStatus(std::move(status)), std::move(result));
                promise.SetValue(std::move(val));
            };

        Connections_->RunDeferred<Ydb::Topic::V1::TopicService, Ydb::Topic::DescribeConsumerRequest, Ydb::Topic::DescribeConsumerResponse>(
            std::move(request),
            extractor,
            &Ydb::Topic::V1::TopicService::Stub::AsyncDescribeConsumer,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

    TAsyncDescribePartitionResult DescribePartition(const std::string& path, i64 partitionId, const TDescribePartitionSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Topic::DescribePartitionRequest>(settings);
        request.set_path(TStringType{path});
        request.set_partition_id(partitionId);

        if (settings.IncludeStats_) {
            request.set_include_stats(true);
        }

        if (settings.IncludeLocation_) {
            request.set_include_location(true);
        }

        auto promise = NThreading::NewPromise<TDescribePartitionResult>();

        auto extractor = [promise](google::protobuf::Any* any, TPlainStatus status) mutable {
            Ydb::Topic::DescribePartitionResult result;
            if (any) {
                any->UnpackTo(&result);
            }

            TDescribePartitionResult val(TStatus(std::move(status)), std::move(result));
            promise.SetValue(std::move(val));
        };

        Connections_->RunDeferred<Ydb::Topic::V1::TopicService, Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
            std::move(request),
            extractor,
            &Ydb::Topic::V1::TopicService::Stub::AsyncDescribePartition,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

    TAsyncStatus CommitOffset(const std::string& path, ui64 partitionId, const std::string& consumerName, ui64 offset,
        const TCommitOffsetSettings& settings) {
        Ydb::Topic::CommitOffsetRequest request = MakeOperationRequest<Ydb::Topic::CommitOffsetRequest>(settings);
        request.set_path(TStringType{path});
        request.set_partition_id(partitionId);
        request.set_consumer(TStringType{consumerName});
        request.set_offset(offset);
        if (settings.ReadSessionId_) {
            request.set_read_session_id(*settings.ReadSessionId_);
        }
        return RunSimple<Ydb::Topic::V1::TopicService, Ydb::Topic::CommitOffsetRequest, Ydb::Topic::CommitOffsetResponse>(
            std::move(request),
            &Ydb::Topic::V1::TopicService::Stub::AsyncCommitOffset,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncStatus ResetOffset(const std::string& path, const std::string& consumerName,
        const TResetOffsetSettings& settings)
    {
        Ydb::Topic::ResetOffsetRequest request = MakeOperationRequest<Ydb::Topic::ResetOffsetRequest>(settings);
        request.set_path(TStringType{path});
        request.set_consumer(TStringType{consumerName});
        switch (settings.Position_) {
            case TResetOffsetSettings::EPosition::Earliest:
                request.mutable_earliest();
                break;
            case TResetOffsetSettings::EPosition::Latest:
                request.mutable_latest();
                break;
            case TResetOffsetSettings::EPosition::FromWrittenAt:
                *request.mutable_from_written_at()->mutable_written_at() =
                    ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(settings.FromWrittenAt_.MilliSeconds());
                break;
            case TResetOffsetSettings::EPosition::Unspecified:
                break;
        }
        return RunSimple<Ydb::Topic::V1::TopicService, Ydb::Topic::ResetOffsetRequest, Ydb::Topic::ResetOffsetResponse>(
            std::move(request),
            &Ydb::Topic::V1::TopicService::Stub::AsyncResetOffset,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncStatus UpdateOffsetsInTransaction(const TTransactionId& tx,
                                            const std::vector<TTopicOffsets>& topics,
                                            const std::string& consumerName,
                                            const TUpdateOffsetsInTransactionSettings& settings)
    {
        auto request = MakeOperationRequest<Ydb::Topic::UpdateOffsetsInTransactionRequest>(settings);

        request.mutable_tx()->set_id(tx.TxId);
        request.mutable_tx()->set_session(tx.SessionId);

        for (auto& t : topics) {
            auto* topic = request.mutable_topics()->Add();
            topic->set_path(TStringType{t.Path});

            for (auto& p : t.Partitions) {
                auto* partition = topic->mutable_partitions()->Add();
                partition->set_partition_id(p.PartitionId);

                for (auto& r : p.Offsets) {
                    auto *range = partition->mutable_partition_offsets()->Add();
                    range->set_start(r.Start);
                    range->set_end(r.End);
                }
            }
        }

        request.set_consumer(TStringType{consumerName});

        return RunSimple<Ydb::Topic::V1::TopicService, Ydb::Topic::UpdateOffsetsInTransactionRequest, Ydb::Topic::UpdateOffsetsInTransactionResponse>(
            std::move(request),
            &Ydb::Topic::V1::TopicService::Stub::AsyncUpdateOffsetsInTransaction,
            TRpcRequestSettings::Make(settings)
        );
    }

    // Runtime API.
    std::shared_ptr<IReadSession> CreateReadSession(const TReadSessionSettings& settings);
    std::shared_ptr<ISimpleBlockingWriteSession> CreateSimpleWriteSession(const TWriteSessionSettings& settings);
    std::shared_ptr<IProducer> CreateProducer(const TProducerSettings& settings);

    template<typename T>
    std::shared_ptr<TTypedProducer<T>> CreateTypedProducer(const TProducerSettings& settings) {
        auto producer = CreateProducer(settings);
        return std::make_shared<TTypedProducer<T>>(producer);
    }

    std::shared_ptr<IWriteSession> CreateWriteSession(const TWriteSessionSettings& settings);
    std::shared_ptr<TWriterMetrics> CreateWriterMetrics(const TWriteSessionSettings& settings) noexcept;
    bool FlushWriterMetrics(TDuration timeout) const;
    std::shared_ptr<TWriteSession> CreateProducerWriteSession(const TWriteSessionSettings& settings,
        bool closeOnInactivePartition, std::shared_ptr<TWriterMetrics> writerMetrics);

private:
    std::shared_ptr<TWriteSession> CreateWriteSessionImpl(const TWriteSessionSettings& settings,
        bool closeOnInactivePartition, std::shared_ptr<TWriterMetrics> writerMetrics, bool producerSubsession);

public:
    using IReadSessionConnectionProcessorFactory =
        ISessionConnectionProcessorFactory<Ydb::Topic::StreamReadMessage::FromClient,
                                           Ydb::Topic::StreamReadMessage::FromServer>;

    std::shared_ptr<IReadSessionConnectionProcessorFactory> CreateReadSessionConnectionProcessorFactory();

    using IWriteSessionConnectionProcessorFactory =
        ISessionConnectionProcessorFactory<Ydb::Topic::StreamWriteMessage::FromClient,
                                           Ydb::Topic::StreamWriteMessage::FromServer>;

    std::shared_ptr<IWriteSessionConnectionProcessorFactory> CreateWriteSessionConnectionProcessorFactory();

    using IDirectReadSessionConnectionProcessorFactory =
    ISessionConnectionProcessorFactory<Ydb::Topic::StreamDirectReadMessage::FromClient,
                                       Ydb::Topic::StreamDirectReadMessage::FromServer>;

    std::shared_ptr<IDirectReadSessionConnectionProcessorFactory> CreateDirectReadSessionConnectionProcessorFactory();

    NYdbGrpc::IQueueClientContextPtr CreateContext() {
        return Connections_->CreateContext();
    }

private:
    const TTopicClientSettings Settings;
    TAdaptiveLock Lock;
    std::once_flag WriterMetricsExecutorInit;
    std::shared_ptr<TWriterMetricsExecutor> WriterMetricsExecutor;
};

} // namespace NYdb::NTopic
