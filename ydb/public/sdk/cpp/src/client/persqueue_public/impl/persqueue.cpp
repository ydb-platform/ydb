#include <ydb/public/sdk/cpp/src/client/persqueue_public/impl/persqueue_impl.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/common.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/include/client.h>

#include <ydb/public/sdk/cpp/src/library/persqueue/obfuscate/obfuscate.h>

#include <util/random/random.h>
#include <util/string/cast.h>
#include <util/string/subst.h>

namespace NYdb::inline Dev::NPersQueue {

namespace {

TDuration ProtoDurationToTDuration(const google::protobuf::Duration& duration) {
    return TDuration::Seconds(duration.seconds()) + TDuration::MicroSeconds(duration.nanos() / 1000);
}

TSharedConsumerSettings ConvertProtoToSharedConsumerSettings(
    const Ydb::PersQueue::V1::TopicSettings::SharedConsumerType& shared)
{
    TSharedConsumerSettings settings;
    settings.KeepMessagesOrder(shared.keep_messages_order());
    if (shared.has_default_processing_timeout()) {
        settings.DefaultProcessingTimeout(ProtoDurationToTDuration(shared.default_processing_timeout()));
    }
    if (shared.has_receive_message_wait_time()) {
        settings.ReceiveMessageWaitTime(ProtoDurationToTDuration(shared.receive_message_wait_time()));
    }
    if (shared.has_receive_message_delay()) {
        settings.ReceiveMessageDelay(ProtoDurationToTDuration(shared.receive_message_delay()));
    }
    if (shared.has_dead_letter_policy()) {
        const auto& policy = shared.dead_letter_policy();
        TSharedConsumerDeadLetterPolicySettings deadLetterPolicy;
        deadLetterPolicy.Enabled(policy.enabled());
        if (policy.has_condition()) {
            deadLetterPolicy.MaxProcessingAttempts(policy.condition().max_processing_attempts());
        }
        if (policy.has_delete_action()) {
            deadLetterPolicy.DeleteAction();
        } else if (policy.has_move_action()) {
            deadLetterPolicy.MoveAction(policy.move_action().dead_letter_queue());
        }
        settings.DeadLetterPolicy(deadLetterPolicy);
    }
    return settings;
}

} // namespace

class TCommonCodecsProvider {
public:
    TCommonCodecsProvider() {
        TCodecMap::GetTheCodecMap().Set((ui32)NYdb::NPersQueue::ECodec::GZIP, std::make_unique<TGzipCodec>());
        TCodecMap::GetTheCodecMap().Set((ui32)NYdb::NPersQueue::ECodec::ZSTD, std::make_unique<TZstdCodec>());
    }
};
TCommonCodecsProvider COMMON_CODECS_PROVIDER;

const std::vector<ECodec>& GetDefaultCodecs() {
    static const std::vector<ECodec> codecs = {};
    return codecs;
}

using TTopicSettingsCreate = TTopicSettings<TCreateTopicSettings>;
using TTopicSettingsAlter = TTopicSettings<TAlterTopicSettings>;

TCredentials::TCredentials(const Ydb::PersQueue::V1::Credentials& settings)
    : Credentials_(settings)
{
    switch (Credentials_.credentials_case()) {
        case Ydb::PersQueue::V1::Credentials::kOauthToken: {
            Mode_ = EMode::OAUTH_TOKEN;
            break;
        }
        case Ydb::PersQueue::V1::Credentials::kJwtParams: {
            Mode_ = EMode::JWT_PARAMS;
            break;
        }
        case Ydb::PersQueue::V1::Credentials::kIam: {
            Mode_ = EMode::IAM;
            break;
        }
        case Ydb::PersQueue::V1::Credentials::CREDENTIALS_NOT_SET: {
            Mode_ = EMode::NOT_SET;
            break;
        }
        default: {
            ythrow yexception() << "unsupported credentials type " << ::NPersQueue::ObfuscateString(Credentials_.ShortDebugString());
        }
    }
}

TCredentials::EMode TCredentials::GetMode() const {
    return Mode_;
}

std::string TCredentials::GetOauthToken() const {
    Y_ENSURE(GetMode() == EMode::OAUTH_TOKEN);
    return Credentials_.oauth_token();
}

std::string TCredentials::GetJwtParams() const {
    Y_ENSURE(GetMode() == EMode::JWT_PARAMS);
    return Credentials_.jwt_params();
}

std::string TCredentials::GetIamEndpoint() const {
    Y_ENSURE(GetMode() == EMode::IAM);
    return Credentials_.iam().endpoint();
}

std::string TCredentials::GetIamServiceAccountKey() const {
    Y_ENSURE(GetMode() == EMode::IAM);
    return Credentials_.iam().service_account_key();
}

TDescribeTopicResult::TDescribeTopicResult(TStatus status, const Ydb::PersQueue::V1::DescribeTopicResult& result)
    : TStatus(std::move(status))
    , TopicSettings_(result.settings())
    , Proto_(result)
{
}

TDescribeTopicResult::TTopicSettings::TTopicSettings(const Ydb::PersQueue::V1::TopicSettings& settings) {
    RetentionPeriod_ = TDuration::MilliSeconds(settings.retention_period_ms());
    SupportedFormat_ = static_cast<EFormat>(settings.supported_format());

    if (settings.has_auto_partitioning_settings()) {
        PartitionsCount_ = settings.auto_partitioning_settings().min_active_partitions();
        MaxPartitionsCount_ = settings.auto_partitioning_settings().max_active_partitions();
        StabilizationWindow_ = TDuration::Seconds(settings.auto_partitioning_settings().partition_write_speed().stabilization_window().seconds());
        UpUtilizationPercent_ = settings.auto_partitioning_settings().partition_write_speed().up_utilization_percent();
        DownUtilizationPercent_ = settings.auto_partitioning_settings().partition_write_speed().down_utilization_percent();
        AutoPartitioningStrategy_ = settings.auto_partitioning_settings().strategy();
    } else {
        PartitionsCount_ = settings.partitions_count();
    }

    for (const auto& codec : settings.supported_codecs()) {
        SupportedCodecs_.push_back(static_cast<ECodec>(codec));
    }
    MaxPartitionStorageSize_ = settings.max_partition_storage_size();
    MaxPartitionWriteSpeed_ = settings.max_partition_write_speed();
    MaxPartitionWriteBurst_ = settings.max_partition_write_burst();
    ClientWriteDisabled_ = settings.client_write_disabled();
    AllowUnauthenticatedRead_ = AllowUnauthenticatedWrite_ = false;
    if (settings.has_metrics_level()) {
        MetricsLevel_ = settings.metrics_level();
    }

    for (auto& pair : settings.attributes()) {
        if (pair.first == "_partitions_per_tablet") {
            PartitionsPerTablet_ = FromString<ui32>(pair.second);
        } else if (pair.first == "_allow_unauthenticated_read") {
            AllowUnauthenticatedRead_ = FromString<bool>(pair.second);
        } else if (pair.first == "_allow_unauthenticated_write") {
            AllowUnauthenticatedWrite_ = FromString<bool>(pair.second);
        } else if (pair.first == "_abc_id") {
            AbcId_ = FromString<ui32>(pair.second);
        } else if (pair.first == "_id" && !pair.second.empty()) {
            TopicId_ = FromString<ui64>(pair.second);
        } else if (pair.first == "_abc_slug") {
            AbcSlug_ = pair.second;
        } else if (pair.first == "_federation_account") {
            FederationAccount_ = pair.second;
        } else if (pair.first == "_write_mode") {
            WriteMode_ = pair.second;
        } else if (pair.first == "_advanced_monitoring") {
            AdvancedMonitoringSettings_ = pair.second;
        } else if (pair.first == "_ydb_replication_consumer") {
            ReplicationConsumer_ = pair.second;
        } else if (pair.first == "_ydb_mirror_consumer_offsets") {
            MirrorConsumerOffsets_ = !pair.second.empty() && FromString<bool>(pair.second);
        }
    }
    for (const auto& readRule : settings.read_rules()) {
        ReadRules_.emplace_back(readRule);
    }
    if (settings.has_remote_mirror_rule()) {
        RemoteMirrorRule_ = settings.remote_mirror_rule();
    }
}


TDescribeTopicResult::TTopicSettings::TReadRule::TReadRule(const Ydb::PersQueue::V1::TopicSettings::ReadRule& settings) {

    ConsumerName_ = settings.consumer_name();
    Important_ = settings.important();
    AvailabilityPeriod_ = TDuration::Seconds(settings.availability_period().seconds());
    StartingMessageTimestamp_ = TInstant::MilliSeconds(settings.starting_message_timestamp_ms());

    SupportedFormat_ = static_cast<EFormat>(settings.supported_format());
    for (const auto& codec : settings.supported_codecs()) {
        SupportedCodecs_.push_back(static_cast<ECodec>(codec));
    }
    Version_ = settings.version();
    ServiceType_ = settings.service_type();
    if (settings.has_shared_consumer_type()) {
        SharedConsumer_ = ConvertProtoToSharedConsumerSettings(settings.shared_consumer_type());
    }
}

TDescribeTopicResult::TTopicSettings::TRemoteMirrorRule::TRemoteMirrorRule(const Ydb::PersQueue::V1::TopicSettings::RemoteMirrorRule& settings)
    : Credentials_(settings.credentials())
{
    Endpoint_ = settings.endpoint();
    TopicPath_ = settings.topic_path();
    ConsumerName_ = settings.consumer_name();
    StartingMessageTimestamp_ = TInstant::MilliSeconds(settings.starting_message_timestamp_ms());
    Database_ = settings.database();
}

TPersQueueClient::TPersQueueClient(const TDriver& driver, const TPersQueueClientSettings& settings)
    : Impl_(std::make_shared<TImpl>(CreateInternalInterface(driver), settings))
{
}

TAsyncStatus TPersQueueClient::CreateTopic(const std::string& path, const TCreateTopicSettings& settings) {
    return Impl_->CreateTopic(path, settings);
}

TAsyncStatus TPersQueueClient::AlterTopic(const std::string& path, const TAlterTopicSettings& settings) {
    return Impl_->AlterTopic(path, settings);
}

TAsyncStatus TPersQueueClient::DropTopic(const std::string& path, const TDropTopicSettings& settings) {
    return Impl_->DropTopic(path, settings);
}

TAsyncStatus TPersQueueClient::AddReadRule(const std::string& path, const TAddReadRuleSettings& settings) {
    return Impl_->AddReadRule(path, settings);
}

TAsyncStatus TPersQueueClient::RemoveReadRule(const std::string& path, const TRemoveReadRuleSettings& settings) {
    return Impl_->RemoveReadRule(path, settings);
}

TAsyncDescribeTopicResult TPersQueueClient::DescribeTopic(const std::string& path, const TDescribeTopicSettings& settings) {
    return Impl_->DescribeTopic(path, settings);
}

std::shared_ptr<IReadSession> TPersQueueClient::CreateReadSession(const TReadSessionSettings& settings) {
    return Impl_->CreateReadSession(settings);
}

std::shared_ptr<IWriteSession> TPersQueueClient::CreateWriteSession(const TWriteSessionSettings& settings) {
    return Impl_->CreateWriteSession(settings);
}

std::shared_ptr<ISimpleBlockingWriteSession> TPersQueueClient::CreateSimpleBlockingWriteSession(
        const TWriteSessionSettings& settings
) {
    return Impl_->CreateSimpleWriteSession(settings);
}

} // namespace NYdb::NPersQueue
