#pragma once

#include "codecs.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <util/datetime/base.h>

#include <limits>

namespace NYdb::inline Dev {
    class TProtoAccessor;

    namespace NScheme {
        struct TPermissions;
    }
}

namespace NYdb::inline Dev::NTopic {

enum class EMeteringMode : uint32_t {
    Unspecified = 0,
    ReservedCapacity = 1,
    RequestUnits = 2,

    Unknown = std::numeric_limits<int>::max(),
};

enum class EAutoPartitioningStrategy: uint32_t {
    Unspecified = 0,
    Disabled = 1,
    ScaleUp = 2,
    ScaleUpAndDown = 3,
    Paused = 4,
};

enum class EConsumerType {
    Unspecified = 0,
    Streaming = 1,
    Shared = 2,
};

enum class EDeadLetterAction {
    Unspecified = 0,
    Delete = 1,
    Move = 2,
};

// 0 - disabled
// 1 - database level metrics
// 2 - object level metrics
// 3 - detailed metrics
using EMetricsLevel = uint32_t;

class TDeadLetterPolicyCondition {
public:
    TDeadLetterPolicyCondition(const Ydb::Topic::DeadLetterPolicyCondition&);

    ui32 GetMaxProcessingAttempts() const;

private:
    ui32 MaxProcessingAttempts_ = 0;
};

class TDeadLetterPolicy {
public:
    TDeadLetterPolicy(const Ydb::Topic::DeadLetterPolicy&);

    bool GetEnabled() const;
    const TDeadLetterPolicyCondition& GetCondition() const;
    EDeadLetterAction GetAction() const;
    const std::string& GetDeadLetterQueue() const;

private:
    bool Enabled_;
    TDeadLetterPolicyCondition Condition_;
    EDeadLetterAction Action_;
    std::string DeadLetterQueue_;

};

class TConsumer {
public:
    TConsumer(const Ydb::Topic::Consumer&);

    const std::string& GetConsumerName() const;
    EConsumerType GetConsumerType() const;
    bool GetImportant() const;
    TDuration GetAvailabilityPeriod() const;
    const TInstant& GetReadFrom() const;
    const std::vector<ECodec>& GetSupportedCodecs() const;
    const std::map<std::string, std::string>& GetAttributes() const;
    bool GetKeepMessagesOrder() const;
    TDuration GetDefaultProcessingTimeout() const;
    TDuration GetReceiveMessageWaitTime() const;
    TDuration GetReceiveMessageDelay() const;
    const TDeadLetterPolicy& GetDeadLetterPolicy() const;

private:
    std::string ConsumerName_;
    EConsumerType ConsumerType_;
    bool Important_;
    TDuration AvailabilityPeriod_;
    TInstant ReadFrom_;
    std::map<std::string, std::string> Attributes_;
    std::vector<ECodec> SupportedCodecs_;
    bool KeepMessagesOrder_;
    TDuration DefaultProcessingTimeout_;
    TDeadLetterPolicy DeadLetterPolicy_;
    TDuration ReceiveMessageWaitTime_;
    TDuration ReceiveMessageDelay_;
};

class TTopicStats {
public:
    TTopicStats(const Ydb::Topic::DescribeTopicResult::TopicStats& topicStats);

    uint64_t GetStoreSizeBytes() const;
    TDuration GetMaxWriteTimeLag() const;
    TInstant GetMinLastWriteTime() const;
    uint64_t GetBytesWrittenPerMinute() const;
    uint64_t GetBytesWrittenPerHour() const;
    uint64_t GetBytesWrittenPerDay() const;

private:
    uint64_t StoreSizeBytes_;
    TInstant MinLastWriteTime_;
    TDuration MaxWriteTimeLag_;
    uint64_t BytesWrittenPerMinute_;
    uint64_t BytesWrittenPerHour_;
    uint64_t BytesWrittenPerDay_;
};


class TPartitionStats {
public:
    TPartitionStats(const Ydb::Topic::PartitionStats& partitionStats);

    uint64_t GetStartOffset() const;
    uint64_t GetEndOffset() const;
    uint64_t GetStoreSizeBytes() const;
    TDuration GetMaxWriteTimeLag() const;
    TInstant GetLastWriteTime() const;
    uint64_t GetBytesWrittenPerMinute() const;
    uint64_t GetBytesWrittenPerHour() const;
    uint64_t GetBytesWrittenPerDay() const;

private:
    uint64_t StartOffset_;
    uint64_t EndOffset_;
    uint64_t StoreSizeBytes_;
    TInstant LastWriteTime_;
    TDuration MaxWriteTimeLag_;
    uint64_t BytesWrittenPerMinute_;
    uint64_t BytesWrittenPerHour_;
    uint64_t BytesWrittenPerDay_;
};

class TPartitionConsumerStats {
public:
    TPartitionConsumerStats(const Ydb::Topic::DescribeConsumerResult::PartitionConsumerStats& partitionStats);
    uint64_t GetCommittedOffset() const;
    uint64_t GetLastReadOffset() const;
    std::string GetReaderName() const;
    std::string GetReadSessionId() const;
    const TInstant& GetLastReadTime() const;
    const TDuration& GetMaxReadTimeLag() const;
    const TDuration& GetMaxWriteTimeLag() const;
    const TDuration& GetMaxCommittedTimeLag() const;

private:
    uint64_t CommittedOffset_;
    int64_t LastReadOffset_;
    std::string ReaderName_;
    std::string ReadSessionId_;
    TInstant LastReadTime_;
    TDuration MaxReadTimeLag_;
    TDuration MaxWriteTimeLag_;
    TDuration MaxCommittedTimeLag_;
};

// Topic partition location
class TPartitionLocation {
public:
    TPartitionLocation(const Ydb::Topic::PartitionLocation& partitionLocation);
    TPartitionLocation(std::int32_t nodeId, std::int64_t generation);
    int32_t GetNodeId() const;
    int64_t GetGeneration() const;

private:
    // Node identificator.
    int32_t NodeId_ = 1;

    // Partition generation.
    int64_t Generation_ = 2;
};

class TPartitionInfo {
public:
    TPartitionInfo(const Ydb::Topic::DescribeTopicResult::PartitionInfo& partitionInfo);
    TPartitionInfo(const Ydb::Topic::DescribeConsumerResult::PartitionInfo& partitionInfo);

    uint64_t GetPartitionId() const;
    bool GetActive() const;
    const std::vector<uint64_t> GetChildPartitionIds() const;
    const std::vector<uint64_t> GetParentPartitionIds() const;

    const std::optional<TPartitionStats>& GetPartitionStats() const;
    const std::optional<TPartitionConsumerStats>& GetPartitionConsumerStats() const;
    const std::optional<TPartitionLocation>& GetPartitionLocation() const;

    const std::optional<std::string>& GetFromBound() const;
    const std::optional<std::string>& GetToBound() const;

private:
    uint64_t PartitionId_;
    bool Active_;
    std::vector<uint64_t> ChildPartitionIds_;
    std::vector<uint64_t> ParentPartitionIds_;

    std::optional<TPartitionStats> PartitionStats_;
    std::optional<TPartitionConsumerStats> PartitionConsumerStats_;
    std::optional<TPartitionLocation> PartitionLocation_;

    std::optional<std::string> FromBound_;
    std::optional<std::string> ToBound_;
};

struct TAlterPartitioningSettings;
struct TAlterTopicSettings;

struct TAutoPartitioningSettings {
friend struct TAutoPartitioningSettingsBuilder;
public:
    TAutoPartitioningSettings()
        : Strategy_(EAutoPartitioningStrategy::Disabled)
        , StabilizationWindow_(TDuration::Seconds(0))
        , DownUtilizationPercent_(0)
        , UpUtilizationPercent_(0) {
    }
    TAutoPartitioningSettings(const Ydb::Topic::AutoPartitioningSettings& settings);
    TAutoPartitioningSettings(EAutoPartitioningStrategy strategy, TDuration stabilizationWindow, ui64 downUtilizationPercent, ui64 upUtilizationPercent)
        : Strategy_(strategy)
        , StabilizationWindow_(stabilizationWindow)
        , DownUtilizationPercent_(downUtilizationPercent)
        , UpUtilizationPercent_(upUtilizationPercent) {}

    void SerializeTo(Ydb::Topic::AutoPartitioningSettings& proto) const;

    EAutoPartitioningStrategy GetStrategy() const;
    TDuration GetStabilizationWindow() const;
    ui32 GetDownUtilizationPercent() const;
    ui32 GetUpUtilizationPercent() const;
private:
    EAutoPartitioningStrategy Strategy_;
    TDuration StabilizationWindow_;
    ui32 DownUtilizationPercent_;
    ui32 UpUtilizationPercent_;
};

struct TAlterAutoPartitioningSettings {
    using TSelf = TAlterAutoPartitioningSettings;
public:
    TAlterAutoPartitioningSettings(TAlterPartitioningSettings& parent): Parent_(parent) {}

    //! Selects which automatic split and merge actions are allowed.
    FLUENT_SETTING_OPTIONAL(EAutoPartitioningStrategy, Strategy);
    //! Sets how long write load must stay beyond a threshold before a partition becomes eligible for scaling.
    FLUENT_SETTING_OPTIONAL(TDuration, StabilizationWindow);
    //! Sets the write utilization threshold below which a partition becomes a merge candidate.
    FLUENT_SETTING_OPTIONAL(ui64, DownUtilizationPercent);
    //! Sets the write utilization threshold above which a partition can split.
    FLUENT_SETTING_OPTIONAL(ui64, UpUtilizationPercent);

    TAlterPartitioningSettings& EndAlterAutoPartitioningSettings() { return Parent_; };

private:
    TAlterPartitioningSettings& Parent_;
};

class TPartitioningSettings {
    using TSelf = TPartitioningSettings;
    friend struct TPartitioningSettingsBuilder;
public:
    TPartitioningSettings() : MinActivePartitions_(0), MaxActivePartitions_(0), PartitionCountLimit_(0), AutoPartitioningSettings_(){}
    TPartitioningSettings(const Ydb::Topic::PartitioningSettings& settings);
    TPartitioningSettings(uint64_t minActivePartitions, uint64_t maxActivePartitions, TAutoPartitioningSettings autoPartitioning = {})
        : MinActivePartitions_(minActivePartitions)
        , MaxActivePartitions_(maxActivePartitions)
        , PartitionCountLimit_(0)
        , AutoPartitioningSettings_(autoPartitioning)
    {
    }

    void SerializeTo(Ydb::Topic::PartitioningSettings& proto) const;

    uint64_t GetMinActivePartitions() const;
    uint64_t GetMaxActivePartitions() const;
    //! @deprecated Use GetMaxActivePartitions() for the automatic split limit.
    uint64_t GetPartitionCountLimit() const;
    TAutoPartitioningSettings GetAutoPartitioningSettings() const;
private:
    uint64_t MinActivePartitions_;
    uint64_t MaxActivePartitions_;
    uint64_t PartitionCountLimit_;
    TAutoPartitioningSettings AutoPartitioningSettings_;
};

struct TAlterTopicSettings;

struct TAlterPartitioningSettings {
    using TSelf = TAlterPartitioningSettings;
public:
    TAlterPartitioningSettings(TAlterTopicSettings& parent): Parent_(parent) {}

    //! Sets the minimum number of active partitions. Automatic merges stop at this count.
    FLUENT_SETTING_OPTIONAL(uint64_t, MinActivePartitions);
    //! Sets the maximum number of active partitions. Zero uses the effective minimum.
    FLUENT_SETTING_OPTIONAL(uint64_t, MaxActivePartitions);

    TAlterTopicSettings& EndAlterTopicPartitioningSettings() { return Parent_; };

    TAlterAutoPartitioningSettings& BeginAlterAutoPartitioningSettings() {
        AutoPartitioningSettings_.emplace(*this);
        return *AutoPartitioningSettings_;
    }

    std::optional<TAlterAutoPartitioningSettings> AutoPartitioningSettings_;

private:
    TAlterTopicSettings& Parent_;
};

class TTopicDescription {
    friend class NYdb::TProtoAccessor;

public:
    TTopicDescription(Ydb::Topic::DescribeTopicResult&& desc);

    const std::string& GetOwner() const;

    const NScheme::TVirtualTimestamp& GetCreationTimestamp() const;

    const std::vector<NScheme::TPermissions>& GetPermissions() const;

    const std::vector<NScheme::TPermissions>& GetEffectivePermissions() const;

    bool GetInterruptInheritance() const;

    const TPartitioningSettings& GetPartitioningSettings() const;

    uint32_t GetTotalPartitionsCount() const;

    const std::vector<TPartitionInfo>& GetPartitions() const;

    const std::vector<ECodec>& GetSupportedCodecs() const;

    const TDuration& GetRetentionPeriod() const;

    std::optional<uint64_t> GetRetentionStorageMb() const;

    uint64_t GetPartitionWriteSpeedBytesPerSecond() const;

    uint64_t GetPartitionWriteBurstBytes() const;

    uint64_t GetPartitionWriteSpeedMessagesPerSecond() const;

    uint64_t GetPartitionWriteBurstMessages() const;

    bool GetContentBasedDeduplication() const;

    const std::map<std::string, std::string>& GetAttributes() const;

    const std::vector<TConsumer>& GetConsumers() const;

    EMeteringMode GetMeteringMode() const;

    const TTopicStats& GetTopicStats() const;

    std::optional<EMetricsLevel> GetMetricsLevel() const;

    void SerializeTo(Ydb::Topic::CreateTopicRequest& request) const;
private:

    const Ydb::Topic::DescribeTopicResult& GetProto() const;

    const Ydb::Topic::DescribeTopicResult Proto_;
    std::vector<TPartitionInfo> Partitions_;
    std::vector<ECodec> SupportedCodecs_;
    TPartitioningSettings PartitioningSettings_;
    TDuration RetentionPeriod_;
    std::optional<uint64_t> RetentionStorageMb_;
    uint64_t PartitionWriteSpeedBytesPerSecond_;
    uint64_t PartitionWriteBurstBytes_;
    uint64_t PartitionWriteSpeedMessagesPerSecond_;
    uint64_t PartitionWriteBurstMessages_;
    EMeteringMode MeteringMode_;
    std::map<std::string, std::string> Attributes_;
    std::vector<TConsumer> Consumers_;

    TTopicStats TopicStats_;

    std::string Owner_;
    NScheme::TVirtualTimestamp CreationTimestamp_;
    bool InterruptInheritance_ = false;
    std::vector<NScheme::TPermissions> Permissions_;
    std::vector<NScheme::TPermissions> EffectivePermissions_;
    std::optional<EMetricsLevel> MetricsLevel_;
    bool ContentBasedDeduplication_;
};

class TConsumerDescription {
    friend class NYdb::TProtoAccessor;

public:
    TConsumerDescription(Ydb::Topic::DescribeConsumerResult&& desc);

    const std::vector<TPartitionInfo>& GetPartitions() const;

    const TConsumer& GetConsumer() const;

private:

    const Ydb::Topic::DescribeConsumerResult& GetProto() const;


    const Ydb::Topic::DescribeConsumerResult Proto_;
    std::vector<TPartitionInfo> Partitions_;
    TConsumer Consumer_;
};

class TPartitionDescription {
    friend class NYdb::TProtoAccessor;

public:
    TPartitionDescription(Ydb::Topic::DescribePartitionResult&& desc);

    const TPartitionInfo& GetPartition() const;
private:
    const Ydb::Topic::DescribePartitionResult& GetProto() const;

    const Ydb::Topic::DescribePartitionResult Proto_;
    TPartitionInfo Partition_;
};

// Result for describe topic request.
struct TDescribeTopicResult : public TStatus {
    friend class NYdb::TProtoAccessor;

    TDescribeTopicResult(TStatus&& status, Ydb::Topic::DescribeTopicResult&& result);

    const TTopicDescription& GetTopicDescription() const;

private:
    TTopicDescription TopicDescription_;
};

// Result for describe consumer request.
struct TDescribeConsumerResult : public TStatus {
    friend class NYdb::TProtoAccessor;

    TDescribeConsumerResult(TStatus&& status, Ydb::Topic::DescribeConsumerResult&& result);

    const TConsumerDescription& GetConsumerDescription() const;

private:
    TConsumerDescription ConsumerDescription_;
};

// Result for describe partition request.
struct TDescribePartitionResult: public TStatus {
    friend class NYdb::TProtoAccessor;

    TDescribePartitionResult(TStatus&& status, Ydb::Topic::DescribePartitionResult&& result);

    const TPartitionDescription& GetPartitionDescription() const;

private:
    TPartitionDescription PartitionDescription_;
};

using TAsyncDescribeTopicResult = NThreading::TFuture<TDescribeTopicResult>;
using TAsyncDescribeConsumerResult = NThreading::TFuture<TDescribeConsumerResult>;
using TAsyncDescribePartitionResult = NThreading::TFuture<TDescribePartitionResult>;

template <class TSettings>
class TAlterAttributesBuilderImpl {
public:
    TAlterAttributesBuilderImpl(TSettings& parent)
    : Parent_(parent)
    { }

    TAlterAttributesBuilderImpl& Alter(const std::string& key, const std::string& value) {
        Parent_.AlterAttributes_[key] = value;
        return *this;
    }

    TAlterAttributesBuilderImpl& Add(const std::string& key, const std::string& value) {
        return Alter(key, value);
    }

    TAlterAttributesBuilderImpl& Drop(const std::string& key) {
        return Alter(key, "");
    }

    TSettings& EndAlterAttributes() { return Parent_; }

private:
    TSettings& Parent_;
};

struct TAlterConsumerSettings;
struct TAlterTopicSettings;

using TAlterConsumerAttributesBuilder = TAlterAttributesBuilderImpl<TAlterConsumerSettings>;
using TAlterTopicAttributesBuilder = TAlterAttributesBuilderImpl<TAlterTopicSettings>;

struct TDeadLetterPolicyConditionSettings {
    using TSelf = TDeadLetterPolicyConditionSettings;

    TDeadLetterPolicyConditionSettings(const Ydb::Topic::DeadLetterPolicyCondition&);
    TDeadLetterPolicyConditionSettings() = default;
    TDeadLetterPolicyConditionSettings(const TSelf&) = default;
    TDeadLetterPolicyConditionSettings(TSelf&&) = default;
    TSelf& operator=(const TSelf&) = default;

    //! Sets how many processing attempts are allowed before the dead-letter action applies.
    FLUENT_SETTING_OPTIONAL(ui32, MaxProcessingAttempts);
};

template<typename TParent>
struct TDeadLetterPolicyConditionBuilder {
    TDeadLetterPolicyConditionBuilder(TParent& parent) : Parent_(parent) {};

    TDeadLetterPolicyConditionBuilder& MaxProcessingAttempts(ui32 maxProcessingAttempts) {
        Parent_.Parent_.DeadLetterPolicy_.Condition_.MaxProcessingAttempts_ = maxProcessingAttempts;
        return *this;
    }

    TParent& EndCondition() { return Parent_; }

private:
    TParent& Parent_;
};

struct TDeadLetterPolicySettings {
    using TSelf = TDeadLetterPolicySettings;

    TDeadLetterPolicySettings() = default;
    TDeadLetterPolicySettings(const Ydb::Topic::DeadLetterPolicy&);

    //! Enables or disables the dead-letter policy.
    FLUENT_SETTING_OPTIONAL(bool, Enabled);
    //! Sets the condition that triggers the dead-letter action.
    FLUENT_SETTING(TDeadLetterPolicyConditionSettings, Condition);
    //! Selects whether to delete or move messages that meet the condition.
    FLUENT_SETTING_DEFAULT(EDeadLetterAction, Action, EDeadLetterAction::Unspecified);
    //! Sets the destination queue for the move action.
    FLUENT_SETTING_OPTIONAL(std::string, DeadLetterQueue);
};

template<typename TParent>
struct TDeadLetterPolicyBuilder {
    using TSelf = TDeadLetterPolicyBuilder;
    friend struct TDeadLetterPolicyConditionBuilder<TSelf>;

    TDeadLetterPolicyBuilder(TParent& parent) : Parent_(parent) {};

    TSelf& Enable() {
        return Enabled(true);
    }

    TSelf& Disable() {
        return Enabled(false);
    }

    TSelf& Enabled(bool enabled) {
        Parent_.DeadLetterPolicy_.Enabled_ = enabled;
        return *this;
    }

    TDeadLetterPolicyConditionBuilder<TSelf> BeginCondition() {
        return TDeadLetterPolicyConditionBuilder<TSelf>(*this);
    }

    TSelf& DeleteAction() {
        Parent_.DeadLetterPolicy_.Action_ = EDeadLetterAction::Delete;
        return *this;
    }

    TSelf& MoveAction(const std::string& deadLetterQueue) {
        Parent_.DeadLetterPolicy_.Action_ = EDeadLetterAction::Move;
        Parent_.DeadLetterPolicy_.DeadLetterQueue_ = deadLetterQueue;
        return *this;
    }

    TParent& EndDeadLetterPolicy() { return Parent_; }

private:
    TParent& Parent_;
};

struct TAlterDeadLetterPolicySettings {
    using TSelf = TAlterDeadLetterPolicySettings;

    //! Enables or disables the existing dead-letter policy.
    FLUENT_SETTING_OPTIONAL(bool, Enabled);
    //! Selects replacement of the move action when changing its destination queue.
    FLUENT_SETTING_DEFAULT(bool, DeadLetterPolicyChanged, false);
    //! Selects an updated dead-letter action.
    FLUENT_SETTING_OPTIONAL(EDeadLetterAction, Action);
    //! Changes the condition that triggers the action.
    FLUENT_SETTING(TDeadLetterPolicyConditionSettings, Condition);
    //! Sets the queue used by the move action.
    FLUENT_SETTING_OPTIONAL(std::string, DeadLetterQueue);
};

template<typename TParent>
struct TAlterDeadLetterPolicyBuilder {
    using TSelf = TAlterDeadLetterPolicyBuilder;
    friend struct TDeadLetterPolicyConditionBuilder<TSelf>;

    TAlterDeadLetterPolicyBuilder(TParent& parent) : Parent_(parent) {};

    TSelf& Enable() {
        return Enabled(true);
    }

    TSelf& Disable() {
        return Enabled(false);
    }

    TSelf& Enabled(bool enabled) {
        Parent_.DeadLetterPolicy_.Enabled_ = enabled;
        return *this;
    }

    TDeadLetterPolicyConditionBuilder<TSelf> BeginCondition() {
        return TDeadLetterPolicyConditionBuilder<TSelf>(*this);
    }

    TSelf& SetDeleteAction() {
        Parent_.DeadLetterPolicy_.DeadLetterPolicyChanged_ = true;
        Parent_.DeadLetterPolicy_.Action_ = EDeadLetterAction::Delete;
        return *this;
    }

    TSelf& AlterMoveAction(const std::string& deadLetterQueue) {
        Parent_.DeadLetterPolicy_.DeadLetterPolicyChanged_ = false;
        Parent_.DeadLetterPolicy_.Action_ = EDeadLetterAction::Move;
        Parent_.DeadLetterPolicy_.DeadLetterQueue_ = deadLetterQueue;
        return *this;
    }

    TSelf& SetMoveAction(const std::string& deadLetterQueue) {
        Parent_.DeadLetterPolicy_.DeadLetterPolicyChanged_ = true;
        Parent_.DeadLetterPolicy_.Action_ = EDeadLetterAction::Move;
        Parent_.DeadLetterPolicy_.DeadLetterQueue_ = deadLetterQueue;
        return *this;
    }

    TParent& EndAlterDeadLetterPolicy() { return Parent_; }

private:
    TParent& Parent_;
};

//! Configures a consumer to add when creating or altering a topic.
template<class TSettings>
struct TConsumerSettings {
    using TSelf = TConsumerSettings;
    using TAttributes = std::map<std::string, std::string>;

    TConsumerSettings(TSettings& parent) : Parent_(parent) {}
    TConsumerSettings(TSettings& parent, const std::string& name) : ConsumerName_(name), Parent_(parent) {}
    TConsumerSettings(TSettings& parent, const Ydb::Topic::Consumer& proto);

    void SerializeTo(Ydb::Topic::Consumer& proto) const;

    //! Sets the non-empty name of the consumer.
    FLUENT_SETTING(std::string, ConsumerName);
    //! Selects streaming or shared consumption. Defaults to streaming.
    FLUENT_SETTING_DEFAULT(EConsumerType, ConsumerType, EConsumerType::Streaming);
    //! Marks the consumer as important so uncommitted messages are protected from normal retention expiry.
    FLUENT_SETTING_DEFAULT(bool, Important, false);
    //! Protects uncommitted messages from retention expiry for at least this duration.
    FLUENT_SETTING_DEFAULT(TDuration, AvailabilityPeriod, TDuration::Zero());
    //! Skips messages whose server write timestamp is earlier than the supplied time.
    FLUENT_SETTING_DEFAULT(TInstant, ReadFrom, TInstant::Zero());

    //! Appends a codec this consumer can handle. An empty list disables the compatibility check.
    FLUENT_SETTING_VECTOR(ECodec, SupportedCodecs);

    //! Preserves order within each message group for a shared consumer.
    FLUENT_SETTING_OPTIONAL(bool, KeepMessagesOrder);
    //! Sets how long a shared consumer has to process a message before it becomes available for redelivery.
    FLUENT_SETTING_OPTIONAL(TDuration, DefaultProcessingTimeout);
    //! Sets the default wait time for receiving a message from an empty queue with a shared consumer.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageWaitTime);
    //! Sets how long a new message remains invisible to a shared consumer after being written.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageDelay);
    //! Configures the dead-letter policy for a shared consumer.
    FLUENT_SETTING(TDeadLetterPolicySettings, DeadLetterPolicy)

    //! Sets the consumer's attributes.
    FLUENT_SETTING(TAttributes, Attributes);

    TConsumerSettings& AddAttribute(const std::string& key, const std::string& value) {
        Attributes_[key] = value;
        return *this;
    }

    TConsumerSettings& SetAttributes(std::map<std::string, std::string>&& attributes) {
        Attributes_ = std::move(attributes);
        return *this;
    }

    TConsumerSettings& SetAttributes(const std::map<std::string, std::string>& attributes) {
        Attributes_ = attributes;
        return *this;
    }

    TConsumerSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SupportedCodecs_ = std::move(codecs);
        return *this;
    }

    TConsumerSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SupportedCodecs_ = codecs;
        return *this;
    }

    TConsumerSettings& SetImportant(bool isImportant) {
        Important_ = isImportant;
        return *this;
    }

    TConsumerSettings& SetAvailiabilityPeriod(TDuration availabilityPeriod) {
        AvailabilityPeriod_ = availabilityPeriod;
        return *this;
    }

    TConsumerSettings& StreamingConsumerType() {
        ConsumerType_ = EConsumerType::Streaming;
        return *this;
    }

    TDeadLetterPolicyBuilder<TSelf> BeginDeadLetterPolicy() {
        return TDeadLetterPolicyBuilder<TSelf>(*this);
    }

    TSettings& EndAddConsumer() { return Parent_; };

private:
    TSettings& Parent_;
};

//! Configures changes to an existing consumer.
struct TAlterConsumerSettings {
    using TSelf = TAlterConsumerSettings;

    using TAlterAttributes = std::map<std::string, std::string>;

    TAlterConsumerSettings(TAlterTopicSettings& parent): Parent_(parent) {}
    TAlterConsumerSettings(TAlterTopicSettings& parent, const std::string& name) : ConsumerName_(name), Parent_(parent) {}

    void SerializeTo(Ydb::Topic::AlterConsumer& proto) const;

    //! Identifies the consumer to modify.
    FLUENT_SETTING(std::string, ConsumerName);
    //! Sets or clears the consumer's important flag.
    FLUENT_SETTING_OPTIONAL(bool, SetImportant);
    //! Sets the minimum retention period for uncommitted messages. Zero resets the override.
    FLUENT_SETTING_OPTIONAL(TDuration, SetAvailabilityPeriod);
    //! Sets the minimum server write timestamp for messages this consumer can read.
    FLUENT_SETTING_OPTIONAL(TInstant, SetReadFrom);

    //! Appends a codec to the replacement list of supported codecs.
    FLUENT_SETTING_OPTIONAL_VECTOR(ECodec, SetSupportedCodecs);

    //! Sets consumer attribute changes. An empty value removes the corresponding attribute.
    FLUENT_SETTING(TAlterAttributes, AlterAttributes);

    //! Changes the processing timeout for a shared consumer before messages can be redelivered.
    FLUENT_SETTING_OPTIONAL(TDuration, DefaultProcessingTimeout);
    //! Changes the default wait time for an empty queue with a shared consumer.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageWaitTime);
    //! Changes how long new messages stay invisible to a shared consumer. Zero enables immediate delivery.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageDelay);
    //! Changes the dead-letter policy for a shared consumer.
    FLUENT_SETTING(TAlterDeadLetterPolicySettings, DeadLetterPolicy);

    TAlterConsumerAttributesBuilder BeginAlterAttributes() {
        return TAlterConsumerAttributesBuilder(*this);
    }

    TAlterConsumerSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SetSupportedCodecs_ = std::move(codecs);
        return *this;
    }

    TAlterConsumerSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SetSupportedCodecs_ = codecs;
        return *this;
    }

    TAlterConsumerSettings& SetAvailabilityPeriod(TDuration availabilityPeriod) {
        SetAvailabilityPeriod_ = availabilityPeriod;
        return *this;
    }

    TAlterDeadLetterPolicyBuilder<TSelf> BeginAlterDeadLetterPolicy() {
        return TAlterDeadLetterPolicyBuilder<TSelf>(*this);
    }

    TAlterTopicSettings& EndAlterConsumer() { return Parent_; };

private:
    TAlterTopicSettings& Parent_;
};

struct TPartitioningSettingsBuilder;
//! Configures a new topic, including its initial consumers.
struct TCreateTopicSettings : public TOperationRequestSettings<TCreateTopicSettings> {

    using TSelf = TCreateTopicSettings;
    using TAttributes = std::map<std::string, std::string>;

    TCreateTopicSettings() = default;
    TCreateTopicSettings(const Ydb::Topic::CreateTopicRequest& proto);

    void SerializeTo(Ydb::Topic::CreateTopicRequest& proto) const;

    //! Sets the active partition bounds and automatic partitioning strategy.
    FLUENT_SETTING(TPartitioningSettings, PartitioningSettings);

    //! Sets how long messages are retained. The SDK default is 24 hours.
    FLUENT_SETTING_DEFAULT(TDuration, RetentionPeriod, TDuration::Hours(24));

    //! Appends a codec writers may use. An empty list disables codec validation.
    FLUENT_SETTING_VECTOR(ECodec, SupportedCodecs);

    //! Sets a storage retention limit per partition in MB. Zero leaves storage unlimited.
    FLUENT_SETTING_DEFAULT(uint64_t, RetentionStorageMb, 0);
    //! Enables content-based deduplication for the topic.
    FLUENT_SETTING_DEFAULT(bool, ContentBasedDeduplication, false);
    //! Selects how usage is metered for a topic in a serverless database.
    FLUENT_SETTING_DEFAULT(EMeteringMode, MeteringMode, EMeteringMode::Unspecified);

    //! Sets the write rate per partition in bytes per second.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteSpeedBytesPerSecond, 0);
    //! Sets the allowed write burst per partition in bytes.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteBurstBytes, 0);
    //! Sets the write rate per partition in messages per second.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteSpeedMessagesPerSecond, 0);
    //! Sets the allowed write burst per partition in messages.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteBurstMessages, 0);

    //! Appends a consumer to create with the topic.
    FLUENT_SETTING_VECTOR(TConsumerSettings<TCreateTopicSettings>, Consumers);

    //! Sets the topic's attributes.
    FLUENT_SETTING(TAttributes, Attributes);

    //! Overrides the database's topic metrics level for this topic.
    FLUENT_SETTING_OPTIONAL(EMetricsLevel, MetricsLevel);

    TCreateTopicSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SupportedCodecs_ = std::move(codecs);
        return *this;
    }

    TCreateTopicSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SupportedCodecs_ = codecs;
        return *this;
    }

    TConsumerSettings<TCreateTopicSettings>& BeginAddSharedConsumer() {
        return BeginAddConsumer(EConsumerType::Shared);
    }

    TConsumerSettings<TCreateTopicSettings>& BeginAddStreamingConsumer() {
        return BeginAddConsumer(EConsumerType::Streaming);
    }

    TConsumerSettings<TCreateTopicSettings>& BeginAddConsumer(EConsumerType consumerType = EConsumerType::Streaming) {
        Consumers_.push_back({*this});
        Consumers_.back().ConsumerType(consumerType);
        return Consumers_.back();
    }

    TConsumerSettings<TCreateTopicSettings>& BeginAddSharedConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Shared);
    }

    TConsumerSettings<TCreateTopicSettings>& BeginAddStreamingConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Streaming);
    }

    TConsumerSettings<TCreateTopicSettings>& BeginAddConsumer(const std::string& name, EConsumerType consumerType = EConsumerType::Streaming) {
        Consumers_.push_back({*this, name});
        Consumers_.back().ConsumerType(consumerType);
        return Consumers_.back();
    }

    TCreateTopicSettings& AddAttribute(const std::string& key, const std::string& value) {
        Attributes_[key] = value;
        return *this;
    }

    TCreateTopicSettings& SetAttributes(std::map<std::string, std::string>&& attributes) {
        Attributes_ = std::move(attributes);
        return *this;
    }

    TCreateTopicSettings& SetAttributes(const std::map<std::string, std::string>& attributes) {
        Attributes_ = attributes;
        return *this;
    }

    TCreateTopicSettings& PartitioningSettings(ui64 minActivePartitions, ui64 maxActivePartitions, TAutoPartitioningSettings autoPartitioningSettings = {}) {
        PartitioningSettings_ = TPartitioningSettings(minActivePartitions, maxActivePartitions, autoPartitioningSettings);
        return *this;
    }

    //! Starts configuring partition bounds and automatic scaling for the new topic.
    TPartitioningSettingsBuilder BeginConfigurePartitioningSettings();
};

struct TAutoPartitioningSettingsBuilder {
    using TSelf = TAutoPartitioningSettingsBuilder;
public:
    TAutoPartitioningSettingsBuilder(TPartitioningSettingsBuilder& parent, TAutoPartitioningSettings& settings): Parent_(parent), Settings_(settings) {}

    //! Selects which automatic split and merge actions are allowed.
    TSelf Strategy(EAutoPartitioningStrategy value) {
        Settings_.Strategy_ = value;
        return *this;
    }

    //! Sets how long write load must stay beyond a threshold before a partition becomes eligible for scaling.
    TSelf StabilizationWindow(TDuration value) {
        Settings_.StabilizationWindow_ = value;
        return *this;
    }

    //! Sets the write utilization threshold below which a partition becomes a merge candidate.
    TSelf DownUtilizationPercent(ui32 value) {
        Settings_.DownUtilizationPercent_ = value;
        return *this;
    }

    //! Sets the write utilization threshold above which a partition can split.
    TSelf UpUtilizationPercent(ui32 value) {
        Settings_.UpUtilizationPercent_ = value;
        return *this;
    }

    TPartitioningSettingsBuilder& EndConfigureAutoPartitioningSettings() {
        return Parent_;
    }

private:
    TPartitioningSettingsBuilder& Parent_;
    TAutoPartitioningSettings& Settings_;
};

struct TPartitioningSettingsBuilder {
    using TSelf = TPartitioningSettingsBuilder;
public:
    TPartitioningSettingsBuilder(TCreateTopicSettings& parent): Parent_(parent) {}

    //! Sets the minimum number of active partitions. Automatic merges stop at this count.
    TSelf MinActivePartitions(uint64_t value) {
        Parent_.PartitioningSettings_.MinActivePartitions_ = value;
        return *this;
    }

    //! Sets the maximum number of active partitions. Zero uses the effective minimum.
    TSelf MaxActivePartitions(uint64_t value) {
        Parent_.PartitioningSettings_.MaxActivePartitions_ = value;
        return *this;
    }

    TAutoPartitioningSettingsBuilder BeginConfigureAutoPartitioningSettings() {
        return {*this, Parent_.PartitioningSettings_.AutoPartitioningSettings_};
    }

    TCreateTopicSettings& EndConfigurePartitioningSettings() {
        return Parent_;
    }

private:
    TCreateTopicSettings& Parent_;
};

//! Configures changes to an existing topic or its consumers.
struct TAlterTopicSettings : public TOperationRequestSettings<TAlterTopicSettings> {

    using TSelf = TAlterTopicSettings;
    using TAlterAttributes = std::map<std::string, std::string>;

    //! Changes how long messages are retained.
    FLUENT_SETTING_OPTIONAL(TDuration, SetRetentionPeriod);
    //! Enables or disables content-based deduplication.
    FLUENT_SETTING_OPTIONAL(bool, SetContentBasedDeduplication);

    //! Appends a codec to the replacement list of codecs writers may use.
    FLUENT_SETTING_OPTIONAL_VECTOR(ECodec, SetSupportedCodecs);

    //! Changes the storage retention limit per partition in MB. Zero leaves storage unlimited.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetRetentionStorageMb);

    //! Changes the write rate per partition in bytes per second.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteSpeedBytesPerSecond);
    //! Changes the allowed write burst per partition in bytes.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteBurstBytes);
    //! Changes the write rate per partition in messages per second.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteSpeedMessagesPerSecond);
    //! Changes the allowed write burst per partition in messages.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteBurstMessages);

    //! Changes how usage is metered for a topic in a serverless database.
    FLUENT_SETTING_OPTIONAL(EMeteringMode, SetMeteringMode);

    //! Appends a consumer to create.
    FLUENT_SETTING_VECTOR(TConsumerSettings<TAlterTopicSettings>, AddConsumers);
    //! Appends the name of a consumer to remove.
    FLUENT_SETTING_VECTOR(std::string, DropConsumers);
    //! Appends changes to an existing consumer.
    FLUENT_SETTING_VECTOR(TAlterConsumerSettings, AlterConsumers);

    //! Sets topic attribute changes. An empty value removes the corresponding attribute.
    FLUENT_SETTING(TAlterAttributes, AlterAttributes);

    TAlterTopicAttributesBuilder BeginAlterAttributes() {
        return TAlterTopicAttributesBuilder(*this);
    }

    TAlterTopicSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SetSupportedCodecs_ = std::move(codecs);
        return *this;
    }

    TAlterTopicSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SetSupportedCodecs_ = codecs;
        return *this;
    }

    TConsumerSettings<TAlterTopicSettings>& BeginAddSharedConsumer() {
        return BeginAddConsumer(EConsumerType::Shared);
    }

    TConsumerSettings<TAlterTopicSettings>& BeginAddStreamingConsumer() {
        return BeginAddConsumer(EConsumerType::Streaming);
    }

    TConsumerSettings<TAlterTopicSettings>& BeginAddConsumer(EConsumerType consumerType = EConsumerType::Streaming) {
        AddConsumers_.push_back({*this});
        AddConsumers_.back().ConsumerType(consumerType);
        return AddConsumers_.back();
    }

    TConsumerSettings<TAlterTopicSettings>& BeginAddSharedConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Shared);
    }

    TConsumerSettings<TAlterTopicSettings>& BeginAddStreamingConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Streaming);
    }

    TConsumerSettings<TAlterTopicSettings>& BeginAddConsumer(const std::string& name, EConsumerType consumerType = EConsumerType::Streaming) {
        AddConsumers_.push_back({*this, name});
        AddConsumers_.back().ConsumerType(consumerType);
        return AddConsumers_.back();
    }

    TAlterConsumerSettings& BeginAlterConsumer() {
        AlterConsumers_.push_back({*this});
        return AlterConsumers_.back();
    }

    TAlterConsumerSettings& BeginAlterConsumer(const std::string& name) {
        AlterConsumers_.push_back({*this, name});
        return AlterConsumers_.back();
    }

    //! Starts configuring changes to partition bounds and automatic scaling.
    TAlterPartitioningSettings& BeginAlterPartitioningSettings() {
        AlterPartitioningSettings_.emplace(*this);
        return *AlterPartitioningSettings_;
    }

    //! Changes the minimum and maximum number of active partitions.
    TAlterTopicSettings& AlterPartitioningSettings(uint64_t minActivePartitions, uint64_t maxActivePartitions) {
        AlterPartitioningSettings_.emplace(*this);
        AlterPartitioningSettings_->MinActivePartitions(minActivePartitions);
        AlterPartitioningSettings_->MaxActivePartitions(maxActivePartitions);
        return *this;
    }

    //! Sets the topic's metrics level override.
    TAlterTopicSettings& SetMetricsLevel(EMetricsLevel level) {
        MetricsLevel_ = level;
        return *this;
    }
    //! Restores inheritance of the database's topic metrics level.
    TAlterTopicSettings& ResetMetricsLevel() {
        MetricsLevel_ = true;
        return *this;
    }

    std::optional<TAlterPartitioningSettings> AlterPartitioningSettings_;
    std::variant<
        bool,         // Reset
        EMetricsLevel // Set
    > MetricsLevel_ = false;
};

inline TPartitioningSettingsBuilder TCreateTopicSettings::BeginConfigurePartitioningSettings() {
    return {*this};
}

//! Request settings for dropping a topic.
struct TDropTopicSettings : public TOperationRequestSettings<TDropTopicSettings> {
    using TOperationRequestSettings<TDropTopicSettings>::TOperationRequestSettings;
};

//! Selects additional information to retrieve alongside the topic configuration.
struct TDescribeTopicSettings : public TOperationRequestSettings<TDescribeTopicSettings> {
    using TSelf = TDescribeTopicSettings;

    //! Includes topic and partition statistics.
    FLUENT_SETTING_DEFAULT(bool, IncludeStats, false);

    //! Includes the location of each partition.
    FLUENT_SETTING_DEFAULT(bool, IncludeLocation, false);
};

//! Selects additional information to retrieve alongside the consumer configuration.
struct TDescribeConsumerSettings : public TOperationRequestSettings<TDescribeConsumerSettings> {
    using TSelf = TDescribeConsumerSettings;

    //! Includes consumer statistics and partition-level statistics.
    FLUENT_SETTING_DEFAULT(bool, IncludeStats, false);

    //! Includes the location of each partition.
    FLUENT_SETTING_DEFAULT(bool, IncludeLocation, false);
};

//! Selects additional information to retrieve for a single partition.
struct TDescribePartitionSettings: public TOperationRequestSettings<TDescribePartitionSettings> {
    using TSelf = TDescribePartitionSettings;

    //! Includes partition statistics such as the offset range and storage size.
    FLUENT_SETTING_DEFAULT(bool, IncludeStats, false);

    //! Includes the partition's location.
    FLUENT_SETTING_DEFAULT(bool, IncludeLocation, false);
};

//! Request settings for committing a consumer offset.
struct TCommitOffsetSettings : public TOperationRequestSettings<TCommitOffsetSettings> {
    //! Associates the commit with the ID returned by IReadSession::GetSessionId().
    //! A commit with an empty session ID can close the consumer's active read session for the partition.
    FLUENT_SETTING_OPTIONAL(std::string, ReadSessionId);
};

//! Selects the target position for TTopicClient::ResetOffset().
//! Call Earliest(), Latest(), or FromWrittenAt() before sending the request.
struct TResetOffsetSettings : public TOperationRequestSettings<TResetOffsetSettings> {
    //! Selects the earliest retained offset on each partition.
    TResetOffsetSettings& Earliest() {
        Position_ = EPosition::Earliest;
        return *this;
    }

    //! Selects the end offset on each partition. Reading resumes with newly written messages.
    TResetOffsetSettings& Latest() {
        Position_ = EPosition::Latest;
        return *this;
    }

    //! Selects the first offset written at or after writtenAt on each partition.
    //! Uses the partition's end offset when no message matches.
    TResetOffsetSettings& FromWrittenAt(TInstant writtenAt) {
        Position_ = EPosition::FromWrittenAt;
        FromWrittenAt_ = writtenAt;
        return *this;
    }

    enum class EPosition {
        Unspecified,
        Earliest,
        Latest,
        FromWrittenAt,
    };

    EPosition Position_ = EPosition::Unspecified;
    TInstant FromWrittenAt_ = TInstant::Zero();
};

}  // namespace NYdb::NTopic
