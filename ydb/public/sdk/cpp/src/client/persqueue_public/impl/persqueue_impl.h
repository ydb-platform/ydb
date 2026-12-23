#pragma once

#include <ydb/public/sdk/cpp/src/client/persqueue_public/impl/aliases.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/common.h>

#include <ydb/public/api/grpc/draft/ydb_persqueue_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/include/client.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <unordered_map>

namespace NYdb::inline Dev::NPersQueue {

class TPersQueueClient::TImpl : public TClientImplCommon<TPersQueueClient::TImpl> {
public:
    // Constructor for main client.
    TImpl(std::shared_ptr<TGRpcConnectionsImpl> connections, const TPersQueueClientSettings& settings)
        : TClientImplCommon(std::move(connections), settings)
        , Settings(settings)
    {
    }

    // Constructor for subclients with endpoints discovered by cluster discovery.
    // Async discovery mode is used because this client is created inside SDK threads.
    // See YDB-1231 and YDB-1232.
    TImpl(const std::string& clusterEndpoint, std::shared_ptr<TGRpcConnectionsImpl> connections, const TPersQueueClientSettings& settings)
        : TClientImplCommon(std::move(connections), settings.Database_, clusterEndpoint, EDiscoveryMode::Async, settings.SslCredentials_, settings.CredentialsProviderFactory_)
        , Settings(settings)
        , CustomEndpoint(clusterEndpoint)
    {
    }

    static void SetProtoDuration(google::protobuf::Duration* proto, TDuration duration) {
        proto->set_seconds(duration.Seconds());
        proto->set_nanos(duration.NanoSecondsOfSecond());
    }

    static void ConvertSharedConsumerToProto(
        const TSharedConsumerSettings& settings,
        Ydb::PersQueue::V1::TopicSettings::SharedConsumerType& shared)
    {
        shared.set_keep_messages_order(settings.KeepMessagesOrder_);
        if (settings.DefaultProcessingTimeout_ != TDuration::Zero()) {
            SetProtoDuration(shared.mutable_default_processing_timeout(), settings.DefaultProcessingTimeout_);
        }
        if (settings.ReceiveMessageWaitTime_ != TDuration::Zero()) {
            SetProtoDuration(shared.mutable_receive_message_wait_time(), settings.ReceiveMessageWaitTime_);
        }
        if (settings.ReceiveMessageDelay_ != TDuration::Zero()) {
            SetProtoDuration(shared.mutable_receive_message_delay(), settings.ReceiveMessageDelay_);
        }

        const auto& deadLetterPolicy = settings.DeadLetterPolicy_;
        if (deadLetterPolicy.Enabled_) {
            auto& protoDeadLetterPolicy = *shared.mutable_dead_letter_policy();
            protoDeadLetterPolicy.set_enabled(true);
            if (deadLetterPolicy.MaxProcessingAttempts_) {
                protoDeadLetterPolicy.mutable_condition()->set_max_processing_attempts(deadLetterPolicy.MaxProcessingAttempts_);
            }
            switch (deadLetterPolicy.Action_) {
                case TSharedConsumerDeadLetterPolicySettings::EAction::Move:
                    protoDeadLetterPolicy.mutable_move_action()->set_dead_letter_queue(
                        TStringType{deadLetterPolicy.DeadLetterQueue_});
                    break;
                case TSharedConsumerDeadLetterPolicySettings::EAction::Delete:
                    protoDeadLetterPolicy.mutable_delete_action();
                    break;
                case TSharedConsumerDeadLetterPolicySettings::EAction::Unspecified:
                    break;
            }
        }
    }

    template<class TReadRule>
    static void ConvertToProtoReadRule(const TReadRule& readRule, Ydb::PersQueue::V1::TopicSettings::ReadRule& rrProps) {
        rrProps.set_consumer_name(TStringType{readRule.ConsumerName_});
        rrProps.set_important(readRule.Important_);
        if (readRule.AvailabilityPeriod_ != TDuration::Zero()) {
            SetProtoDuration(rrProps.mutable_availability_period(), readRule.AvailabilityPeriod_);
        }
        rrProps.set_starting_message_timestamp_ms(readRule.StartingMessageTimestamp_.MilliSeconds());
        rrProps.set_version(readRule.Version_);
        rrProps.set_supported_format(static_cast<Ydb::PersQueue::V1::TopicSettings::Format>(readRule.SupportedFormat_));
        for (const auto& codec : readRule.SupportedCodecs_) {
            rrProps.add_supported_codecs((static_cast<Ydb::PersQueue::V1::Codec>(codec)));
        }
        rrProps.set_service_type(TStringType{readRule.ServiceType_});
        if (readRule.SharedConsumer_) {
            ConvertSharedConsumerToProto(readRule.SharedConsumer_.value(), *rrProps.mutable_shared_consumer_type());
        }
    }

    template <class TRequest, class TSettings>
    static TRequest MakePropsCreateOrAlterRequest(const std::string& path, const TSettings& settings) {
        TRequest request = MakeOperationRequest<TRequest>(settings);
        request.set_path(TStringType{path});

        Ydb::PersQueue::V1::TopicSettings& props = *request.mutable_settings();

        props.set_partitions_count(settings.PartitionsCount_);

        bool autoPartitioningSettingsDefined = false;
        if (settings.MaxPartitionsCount_.has_value()) {
            props.mutable_auto_partitioning_settings()->set_max_active_partitions(*settings.MaxPartitionsCount_);
            autoPartitioningSettingsDefined = true;
        }
        if (settings.AutoPartitioningStrategy_.has_value()) {
            props.mutable_auto_partitioning_settings()->set_strategy(*settings.AutoPartitioningStrategy_);
            autoPartitioningSettingsDefined = true;
        }
        if (settings.DownUtilizationPercent_.has_value()) {
            props.mutable_auto_partitioning_settings()->mutable_partition_write_speed()->set_down_utilization_percent(*settings.DownUtilizationPercent_);
            autoPartitioningSettingsDefined = true;
        }
        if (settings.UpUtilizationPercent_.has_value()) {
            props.mutable_auto_partitioning_settings()->mutable_partition_write_speed()->set_up_utilization_percent(*settings.UpUtilizationPercent_);
            autoPartitioningSettingsDefined = true;
        }
        if (settings.StabilizationWindow_.has_value()) {
            props.mutable_auto_partitioning_settings()->mutable_partition_write_speed()->mutable_stabilization_window()->set_seconds((*settings.StabilizationWindow_).Seconds());
            autoPartitioningSettingsDefined = true;
        }

        if (autoPartitioningSettingsDefined) {
            props.mutable_auto_partitioning_settings()->set_min_active_partitions(settings.PartitionsCount_);
        }

        props.set_retention_period_ms(settings.RetentionPeriod_.MilliSeconds());
        props.set_supported_format(static_cast<Ydb::PersQueue::V1::TopicSettings::Format>(settings.SupportedFormat_));
        for (const auto& codec : settings.SupportedCodecs_) {
            props.add_supported_codecs((static_cast<Ydb::PersQueue::V1::Codec>(codec)));
        }
        props.set_max_partition_storage_size(settings.MaxPartitionStorageSize_);
        props.set_max_partition_write_speed(settings.MaxPartitionWriteSpeed_);
        props.set_max_partition_write_burst(settings.MaxPartitionWriteBurst_);
        props.set_client_write_disabled(settings.ClientWriteDisabled_);
        (*props.mutable_attributes())["_allow_unauthenticated_read"] = settings.AllowUnauthenticatedRead_ ? "true" : "false";
        (*props.mutable_attributes())["_allow_unauthenticated_write"] = settings.AllowUnauthenticatedWrite_ ? "true" : "false";
        if (settings.PartitionsPerTablet_) (*props.mutable_attributes())["_partitions_per_tablet"] = ToString(*settings.PartitionsPerTablet_);
        if (settings.AbcId_) (*props.mutable_attributes())["_abc_id"] = ToString(*settings.AbcId_);
        if (settings.TopicId_) (*props.mutable_attributes())["_id"] = ToString(*settings.TopicId_);
        if (settings.AbcSlug_) (*props.mutable_attributes())["_abc_slug"] = *settings.AbcSlug_;
        if (settings.FederationAccount_) (*props.mutable_attributes())["_federation_account"] = ToString(*settings.FederationAccount_);
        if (settings.WriteMode_) (*props.mutable_attributes())["_write_mode"] = *settings.WriteMode_;
        if (settings.MetricsLevel_.has_value()) { props.set_metrics_level(*settings.MetricsLevel_); }
        if (settings.AdvancedMonitoringSettings_.has_value()) (*props.mutable_attributes())["_advanced_monitoring"] = *settings.AdvancedMonitoringSettings_;
        if (settings.ReplicationConsumer_.has_value()) (*props.mutable_attributes())["_ydb_replication_consumer"] = *settings.ReplicationConsumer_;
        if (settings.MirrorConsumerOffsets_.has_value()) (*props.mutable_attributes())["_ydb_mirror_consumer_offsets"] = *settings.MirrorConsumerOffsets_ ? "true" : "false";

        for (const auto& readRule : settings.ReadRules_) {
            Ydb::PersQueue::V1::TopicSettings::ReadRule& rrProps = *props.add_read_rules();
            ConvertToProtoReadRule(readRule, rrProps);
        }

        if (settings.RemoteMirrorRule_) {
            auto rmr = props.mutable_remote_mirror_rule();
            rmr->set_endpoint(TStringType{settings.RemoteMirrorRule_.value().Endpoint_});
            rmr->set_topic_path(TStringType{settings.RemoteMirrorRule_.value().TopicPath_});
            rmr->set_consumer_name(TStringType{settings.RemoteMirrorRule_.value().ConsumerName_});
            rmr->set_starting_message_timestamp_ms(settings.RemoteMirrorRule_.value().StartingMessageTimestamp_.MilliSeconds());
            const auto& credentials = settings.RemoteMirrorRule_.value().Credentials_;
            switch (credentials.GetMode()) {
                case TCredentials::EMode::OAUTH_TOKEN: {
                    rmr->mutable_credentials()->set_oauth_token(credentials.GetOauthToken());
                    break;
                }
                case TCredentials::EMode::JWT_PARAMS: {
                    rmr->mutable_credentials()->set_jwt_params(credentials.GetJwtParams());
                    break;
                }
                case TCredentials::EMode::IAM: {
                    rmr->mutable_credentials()->mutable_iam()->set_endpoint(credentials.GetIamEndpoint());
                    rmr->mutable_credentials()->mutable_iam()->set_service_account_key(credentials.GetIamServiceAccountKey());
                    break;
                }
                case TCredentials::EMode::NOT_SET: {
                    break;
                }
                default: {
                    ythrow yexception() << "unsupported credentials type for remote mirror rule";
                }
            }
            rmr->set_database(TStringType{settings.RemoteMirrorRule_.value().Database_});
        }
        return request;
    }

    void ProvideCodec(ECodec codecId, std::unique_ptr<ICodec>&& codecImpl) {
        with_lock(Lock) {
            if (ProvidedCodecs->contains(codecId)) {
                throw yexception() << "codec with id " << ui32(codecId) << " already provided";
            }
            (*ProvidedCodecs)[codecId] = std::move(codecImpl);
        }
    }

    void OverrideCodec(ECodec codecId, std::unique_ptr<ICodec>&& codecImpl) {
        with_lock(Lock) {
            (*ProvidedCodecs)[codecId] = std::move(codecImpl);
        }
    }

    const ICodec* GetCodecImplOrThrow(ECodec codecId) const {
        with_lock(Lock) {
            if (!ProvidedCodecs->contains(codecId)) {
                throw yexception() << "codec with id " << ui32(codecId) << " not provided";
            }
            return ProvidedCodecs->at(codecId).get();
        }
    }

    std::shared_ptr<std::unordered_map<ECodec, std::unique_ptr<ICodec>>> GetProvidedCodecs() const {
        return ProvidedCodecs;
    }

    TAsyncStatus CreateTopic(const std::string& path, const TCreateTopicSettings& settings) {
        auto request = MakePropsCreateOrAlterRequest<Ydb::PersQueue::V1::CreateTopicRequest>(path,
            settings.PartitionsPerTablet_ ? settings : TCreateTopicSettings(settings).PartitionsPerTablet(2));

        return RunSimple<Ydb::PersQueue::V1::PersQueueService, Ydb::PersQueue::V1::CreateTopicRequest, Ydb::PersQueue::V1::CreateTopicResponse>(
            std::move(request),
            &Ydb::PersQueue::V1::PersQueueService::Stub::AsyncCreateTopic,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncStatus AlterTopic(const std::string& path, const TAlterTopicSettings& settings) {
        auto request = MakePropsCreateOrAlterRequest<Ydb::PersQueue::V1::AlterTopicRequest>(path, settings);

        return RunSimple<Ydb::PersQueue::V1::PersQueueService, Ydb::PersQueue::V1::AlterTopicRequest, Ydb::PersQueue::V1::AlterTopicResponse>(
            std::move(request),
            &Ydb::PersQueue::V1::PersQueueService::Stub::AsyncAlterTopic,
            TRpcRequestSettings::Make(settings));
    }


    TAsyncStatus DropTopic(const std::string& path, const TDropTopicSettings& settings) {
        auto request = MakeOperationRequest<Ydb::PersQueue::V1::DropTopicRequest>(settings);
        request.set_path(TStringType{path});

        return RunSimple<Ydb::PersQueue::V1::PersQueueService, Ydb::PersQueue::V1::DropTopicRequest, Ydb::PersQueue::V1::DropTopicResponse>(
            std::move(request),
            &Ydb::PersQueue::V1::PersQueueService::Stub::AsyncDropTopic,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncStatus AddReadRule(const std::string& path, const TAddReadRuleSettings& settings) {
        auto request = MakeOperationRequest<Ydb::PersQueue::V1::AddReadRuleRequest>(settings);
        request.set_path(TStringType{path});
        ConvertToProtoReadRule(settings.ReadRule_, *request.mutable_read_rule());
        return RunSimple<Ydb::PersQueue::V1::PersQueueService, Ydb::PersQueue::V1::AddReadRuleRequest, Ydb::PersQueue::V1::AddReadRuleResponse>(
                std::move(request),
                &Ydb::PersQueue::V1::PersQueueService::Stub::AsyncAddReadRule,
                TRpcRequestSettings::Make(settings));
    }

    TAsyncStatus RemoveReadRule(const std::string& path, const TRemoveReadRuleSettings& settings) {
        auto request = MakeOperationRequest<Ydb::PersQueue::V1::RemoveReadRuleRequest>(settings);
        request.set_path(TStringType{path});

        request.set_consumer_name(TStringType{settings.ConsumerName_});
        return RunSimple<Ydb::PersQueue::V1::PersQueueService, Ydb::PersQueue::V1::RemoveReadRuleRequest, Ydb::PersQueue::V1::RemoveReadRuleResponse>(
                std::move(request),
                &Ydb::PersQueue::V1::PersQueueService::Stub::AsyncRemoveReadRule,
                TRpcRequestSettings::Make(settings));
    }


    TAsyncDescribeTopicResult DescribeTopic(const std::string& path, const TDescribeTopicSettings& settings) {
        auto request = MakeOperationRequest<Ydb::PersQueue::V1::DescribeTopicRequest>(settings);
        request.set_path(TStringType{path});

        auto promise = NThreading::NewPromise<TDescribeTopicResult>();

        auto extractor = [promise]
            (google::protobuf::Any* any, TPlainStatus status) mutable {
                Ydb::PersQueue::V1::DescribeTopicResult result;
                if (any) {
                    any->UnpackTo(&result);
                }

                TDescribeTopicResult val(TStatus(std::move(status)), result);
                promise.SetValue(std::move(val));
            };

        Connections_->RunDeferred<Ydb::PersQueue::V1::PersQueueService, Ydb::PersQueue::V1::DescribeTopicRequest, Ydb::PersQueue::V1::DescribeTopicResponse>(
            std::move(request),
            extractor,
            &Ydb::PersQueue::V1::PersQueueService::Stub::AsyncDescribeTopic,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

    // Runtime API.
    std::shared_ptr<IReadSession> CreateReadSession(const TReadSessionSettings& settings);
    std::shared_ptr<ISimpleBlockingWriteSession> CreateSimpleWriteSession(const TWriteSessionSettings& settings);
    std::shared_ptr<IWriteSession> CreateWriteSession(const TWriteSessionSettings& settings);

    std::shared_ptr<TImpl> GetClientForEndpoint(const std::string& clusterEndoint);

    using IReadSessionConnectionProcessorFactory = ISessionConnectionProcessorFactory<Ydb::PersQueue::V1::MigrationStreamingReadClientMessage, Ydb::PersQueue::V1::MigrationStreamingReadServerMessage>;

    std::shared_ptr<IReadSessionConnectionProcessorFactory> CreateReadSessionConnectionProcessorFactory();

    using IWriteSessionConnectionProcessorFactory = ISessionConnectionProcessorFactory<
            Ydb::PersQueue::V1::StreamingWriteClientMessage,
            Ydb::PersQueue::V1::StreamingWriteServerMessage>;

    std::shared_ptr<IWriteSessionConnectionProcessorFactory> CreateWriteSessionConnectionProcessorFactory();

    NYdbGrpc::IQueueClientContextPtr CreateContext() {
        return Connections_->CreateContext();
    }

private:
    const TPersQueueClientSettings Settings;
    const std::string CustomEndpoint;
    TAdaptiveLock Lock;
    std::shared_ptr<std::unordered_map<ECodec, std::unique_ptr<ICodec>>> ProvidedCodecs = std::make_shared<std::unordered_map<ECodec, std::unique_ptr<ICodec>>>();
    std::unordered_map<std::string, std::shared_ptr<TImpl>> Subclients; // Endpoint -> Subclient.
};

} // namespace NYdb::NPersQueue
