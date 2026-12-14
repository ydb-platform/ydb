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

//! Selects the metering model for topics in serverless databases.
enum class EMeteringMode : uint32_t {
    Unspecified = 0,
    ReservedCapacity = 1,
    RequestUnits = 2,

    Unknown = std::numeric_limits<int>::max(),
};

//! Controls whether topic partitions can split, merge, or pause automatic scaling.
enum class EAutoPartitioningStrategy: uint32_t {
    Unspecified = 0,
    Disabled = 1,
    ScaleUp = 2,
    ScaleUpAndDown = 3,
    Paused = 4,
};

//! Selects streaming consumption or shared queue-style consumption.
enum class EConsumerType {
    Unspecified = 0,
    Streaming = 1,
    Shared = 2,
};

//! Action to apply when a message reaches the shared consumer dead-letter threshold.
enum class EDeadLetterAction {
    Unspecified = 0,
    Delete = 1,
    Move = 2,
};

// 0 - disabled
// 1 - database level metrics
// 2 - object level metrics
// 3 - detailed metrics
//! Topic metrics granularity. 0 disables metrics, 1 selects database, 2 selects object, and 3 selects detailed metrics.
using EMetricsLevel = uint32_t;

//! Condition that triggers a shared consumer dead-letter action.
class TDeadLetterPolicyCondition {
public:
    TDeadLetterPolicyCondition(const Ydb::Topic::DeadLetterPolicyCondition&);

    //! Returns the number of processing attempts allowed before the action applies.
    ui32 GetMaxProcessingAttempts() const;

private:
    ui32 MaxProcessingAttempts_ = 0;
};

//! Dead-letter configuration reported for a shared consumer.
class TDeadLetterPolicy {
public:
    TDeadLetterPolicy(const Ydb::Topic::DeadLetterPolicy&);

    //! Returns whether the policy is enabled.
    bool GetEnabled() const;
    const TDeadLetterPolicyCondition& GetCondition() const;
    //! Returns the configured delete or move action.
    EDeadLetterAction GetAction() const;
    //! Returns the destination queue for the move action.
    const std::string& GetDeadLetterQueue() const;

private:
    bool Enabled_;
    TDeadLetterPolicyCondition Condition_;
    EDeadLetterAction Action_;
    std::string DeadLetterQueue_;

};

//! Configuration of one consumer as reported by a describe request.
class TConsumer {
public:
    TConsumer(const Ydb::Topic::Consumer&);

    const std::string& GetConsumerName() const;
    EConsumerType GetConsumerType() const;
    //! Returns whether this consumer protects unread messages from normal retention expiry.
    bool GetImportant() const;
    //! Returns the minimum retention period for uncommitted messages, if configured.
    TDuration GetAvailabilityPeriod() const;
    //! Returns the earliest eligible server write timestamp for this consumer.
    const TInstant& GetReadFrom() const;
    const std::vector<ECodec>& GetSupportedCodecs() const;
    const std::map<std::string, std::string>& GetAttributes() const;
    //! Returns the shared consumer setting for preserving order within a message group.
    bool GetKeepMessagesOrder() const;
    //! Returns the shared consumer visibility timeout while a message is being processed.
    TDuration GetDefaultProcessingTimeout() const;
    //! Returns the shared consumer default wait for an empty queue.
    TDuration GetReceiveMessageWaitTime() const;
    //! Returns the shared consumer default delay before a new message becomes visible.
    TDuration GetReceiveMessageDelay() const;
    //! Returns the shared consumer dead-letter configuration.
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

//! Aggregate statistics returned when topic statistics are requested.
class TTopicStats {
public:
    TTopicStats(const Ydb::Topic::DescribeTopicResult::TopicStats& topicStats);

    //! Returns the approximate storage size of the topic in bytes.
    uint64_t GetStoreSizeBytes() const;
    //! Returns the maximum reported delay between message creation and writing.
    TDuration GetMaxWriteTimeLag() const;
    //! Returns the earliest last-write timestamp across the topic partitions.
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


//! Statistics for the retained data and write activity of one partition.
class TPartitionStats {
public:
    TPartitionStats(const Ydb::Topic::PartitionStats& partitionStats);

    //! Returns the start of the partition offset range.
    uint64_t GetStartOffset() const;
    //! Returns the exclusive end of the partition offset range.
    uint64_t GetEndOffset() const;
    //! Returns the approximate partition storage size in bytes.
    uint64_t GetStoreSizeBytes() const;
    TDuration GetMaxWriteTimeLag() const;
    //! Returns the timestamp of the most recent partition write.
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

//! Reported read and commit positions of a consumer on one partition.
class TPartitionConsumerStats {
public:
    TPartitionConsumerStats(const Ydb::Topic::DescribeConsumerResult::PartitionConsumerStats& partitionStats);
    //! Returns the next offset after the committed range.
    uint64_t GetCommittedOffset() const;
    //! Returns the next offset after the last message read. Before a read, returns the committed offset.
    uint64_t GetLastReadOffset() const;
    std::string GetReaderName() const;
    //! Returns the read session currently associated with this partition.
    std::string GetReadSessionId() const;
    const TInstant& GetLastReadTime() const;
    //! Returns the reported maximum delay from server write to consumption.
    const TDuration& GetMaxReadTimeLag() const;
    //! Returns the reported maximum delay from message creation to server write.
    const TDuration& GetMaxWriteTimeLag() const;
    //! Returns the reported age of the last committed message.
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
//! Location of a topic partition and the generation of that assignment.
class TPartitionLocation {
public:
    TPartitionLocation(const Ydb::Topic::PartitionLocation& partitionLocation);
    TPartitionLocation(std::int32_t nodeId, std::int64_t generation);
    //! Returns the ID of the node hosting the partition.
    int32_t GetNodeId() const;
    //! Returns the reported partition generation.
    int64_t GetGeneration() const;

private:
    // Node identificator.
    int32_t NodeId_ = 1;

    // Partition generation.
    int64_t Generation_ = 2;
};

//! Metadata for a topic partition, including split and merge lineage.
class TPartitionInfo {
public:
    TPartitionInfo(const Ydb::Topic::DescribeTopicResult::PartitionInfo& partitionInfo);
    TPartitionInfo(const Ydb::Topic::DescribeConsumerResult::PartitionInfo& partitionInfo);

    uint64_t GetPartitionId() const;
    //! Returns whether the partition is open for writes.
    bool GetActive() const;
    //! Returns the partitions created by splitting or merging this partition.
    const std::vector<uint64_t> GetChildPartitionIds() const;
    //! Returns the partitions from which this partition was created.
    const std::vector<uint64_t> GetParentPartitionIds() const;

    //! Returns partition statistics when included in the response.
    const std::optional<TPartitionStats>& GetPartitionStats() const;
    //! Returns consumer statistics for this partition when included in the response.
    const std::optional<TPartitionConsumerStats>& GetPartitionConsumerStats() const;
    //! Returns the partition location when the describe request requested it.
    const std::optional<TPartitionLocation>& GetPartitionLocation() const;

    //! Returns the lower routing-key bound, if any.
    const std::optional<std::string>& GetFromBound() const;
    //! Returns the upper routing-key bound, if any.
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

//! Automatic split and merge policy based on partition write load.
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
    //! Returns the observation window used to evaluate sustained write load.
    TDuration GetStabilizationWindow() const;
    //! Returns the write utilization threshold for considering a merge.
    ui32 GetDownUtilizationPercent() const;
    //! Returns the write utilization threshold for considering a split.
    ui32 GetUpUtilizationPercent() const;
private:
    EAutoPartitioningStrategy Strategy_;
    TDuration StabilizationWindow_;
    ui32 DownUtilizationPercent_;
    ui32 UpUtilizationPercent_;
};

//! Updates the automatic split and merge policy in an alter-topic request.
struct TAlterAutoPartitioningSettings {
    using TSelf = TAlterAutoPartitioningSettings;
public:
    TAlterAutoPartitioningSettings(TAlterPartitioningSettings& parent): Parent_(parent) {}

    //! @fn TSelf& Strategy(const std::optional<EAutoPartitioningStrategy>& value)
    //! Selects which automatic split and merge actions are allowed.
    FLUENT_SETTING_OPTIONAL(EAutoPartitioningStrategy, Strategy);
    //! @fn TSelf& StabilizationWindow(const std::optional<TDuration>& value)
    //! Sets how long write load must stay beyond a threshold before a partition becomes eligible for scaling.
    FLUENT_SETTING_OPTIONAL(TDuration, StabilizationWindow);
    //! @fn TSelf& DownUtilizationPercent(const std::optional<ui64>& value)
    //! Sets the write utilization threshold below which a partition becomes a merge candidate.
    FLUENT_SETTING_OPTIONAL(ui64, DownUtilizationPercent);
    //! @fn TSelf& UpUtilizationPercent(const std::optional<ui64>& value)
    //! Sets the write utilization threshold above which a partition can split.
    FLUENT_SETTING_OPTIONAL(ui64, UpUtilizationPercent);

    //! Returns the parent partitioning settings.
    TAlterPartitioningSettings& EndAlterAutoPartitioningSettings() { return Parent_; };

private:
    TAlterPartitioningSettings& Parent_;
};

//! Partition count bounds and automatic scaling policy of a topic.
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

    //! Returns the minimum number of active partitions for automatic scaling.
    uint64_t GetMinActivePartitions() const;
    //! Returns the maximum number of active partitions for automatic scaling.
    uint64_t GetMaxActivePartitions() const;
   //! Returns the maximum number of active partitions for automatic scaling.
    //! Returns the legacy total partition limit, which counted read-only partitions. Returns zero if unset.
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

//! Updates active partition counts and automatic scaling in an alter-topic request.
struct TAlterPartitioningSettings {
    using TSelf = TAlterPartitioningSettings;
public:
    TAlterPartitioningSettings(TAlterTopicSettings& parent): Parent_(parent) {}

    //! @fn TSelf& MinActivePartitions(const std::optional<uint64_t>& value)
    //! Sets the minimum number of active partitions. Automatic merges stop at this count.
    FLUENT_SETTING_OPTIONAL(uint64_t, MinActivePartitions);
    //! @fn TSelf& MaxActivePartitions(const std::optional<uint64_t>& value)
    //! Sets the maximum number of active partitions. Zero uses the effective minimum.
    FLUENT_SETTING_OPTIONAL(uint64_t, MaxActivePartitions);

    //! Returns the parent topic settings.
    TAlterTopicSettings& EndAlterTopicPartitioningSettings() { return Parent_; };

    //! Starts editing the automatic split and merge policy.
    TAlterAutoPartitioningSettings& BeginAlterAutoPartitioningSettings() {
        AutoPartitioningSettings_.emplace(*this);
        return *AutoPartitioningSettings_;
    }

    std::optional<TAlterAutoPartitioningSettings> AutoPartitioningSettings_;

private:
    TAlterTopicSettings& Parent_;
};

//! Topic configuration and partition metadata returned by DescribeTopic().
class TTopicDescription {
    friend class NYdb::TProtoAccessor;

public:
    TTopicDescription(Ydb::Topic::DescribeTopicResult&& desc);

    const std::string& GetOwner() const;

    //! Returns the virtual timestamp at which the topic was created.
    const NScheme::TVirtualTimestamp& GetCreationTimestamp() const;

    const std::vector<NScheme::TPermissions>& GetPermissions() const;

    //! Returns the permissions effective on this topic, including inherited permissions.
    const std::vector<NScheme::TPermissions>& GetEffectivePermissions() const;

    //! Returns whether the topic blocks permission inheritance.
    bool GetInterruptInheritance() const;

    const TPartitioningSettings& GetPartitioningSettings() const;

    //! Returns the reported total partition count.
    uint32_t GetTotalPartitionsCount() const;

    //! Returns partition metadata and any requested per-partition statistics or locations.
    const std::vector<TPartitionInfo>& GetPartitions() const;

    const std::vector<ECodec>& GetSupportedCodecs() const;

    //! Returns the configured time-based retention period.
    const TDuration& GetRetentionPeriod() const;

    //! Returns the storage retention limit in MB, when reported.
    std::optional<uint64_t> GetRetentionStorageMb() const;

    uint64_t GetPartitionWriteSpeedBytesPerSecond() const;

    uint64_t GetPartitionWriteBurstBytes() const;

    uint64_t GetPartitionWriteSpeedMessagesPerSecond() const;

    uint64_t GetPartitionWriteBurstMessages() const;

    bool GetContentBasedDeduplication() const;

    const std::map<std::string, std::string>& GetAttributes() const;

    const std::vector<TConsumer>& GetConsumers() const;

    EMeteringMode GetMeteringMode() const;

    //! Returns the statistics payload. Request IncludeStats for populated statistics.
    const TTopicStats& GetTopicStats() const;

    //! Returns the topic metrics level override, if present.
    std::optional<EMetricsLevel> GetMetricsLevel() const;

    //! Copies the settings represented by this description into a create-topic request.
    //! Set partition_total_read_speed_bytes_per_second explicitly to preserve the aggregate read byte limit.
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

//! Consumer settings and per-partition information returned by DescribeConsumer().
class TConsumerDescription {
    friend class NYdb::TProtoAccessor;

public:
    TConsumerDescription(Ydb::Topic::DescribeConsumerResult&& desc);

    //! Returns partition metadata and requested consumer statistics for each partition.
    const std::vector<TPartitionInfo>& GetPartitions() const;

    const TConsumer& GetConsumer() const;

private:

    const Ydb::Topic::DescribeConsumerResult& GetProto() const;


    const Ydb::Topic::DescribeConsumerResult Proto_;
    std::vector<TPartitionInfo> Partitions_;
    TConsumer Consumer_;
};

//! One partition and its requested statistics or location.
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

//! Result of describing a topic.
struct TDescribeTopicResult : public TStatus {
    friend class NYdb::TProtoAccessor;

    TDescribeTopicResult(TStatus&& status, Ydb::Topic::DescribeTopicResult&& result);

    //! Returns the topic description. Check the operation status before using it.
    const TTopicDescription& GetTopicDescription() const;

private:
    TTopicDescription TopicDescription_;
};

//! Result of describing a consumer.
struct TDescribeConsumerResult : public TStatus {
    friend class NYdb::TProtoAccessor;

    TDescribeConsumerResult(TStatus&& status, Ydb::Topic::DescribeConsumerResult&& result);

    //! Returns the consumer description. Check the operation status before using it.
    const TConsumerDescription& GetConsumerDescription() const;

private:
    TConsumerDescription ConsumerDescription_;
};

//! Result of describing a partition.
struct TDescribePartitionResult: public TStatus {
    friend class NYdb::TProtoAccessor;

    TDescribePartitionResult(TStatus&& status, Ydb::Topic::DescribePartitionResult&& result);

    //! Returns the partition description. Check the operation status before using it.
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

    //! Returns the parent settings after recording the requested attribute changes.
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

    //! @fn TSelf& MaxProcessingAttempts(const std::optional<ui32>& value)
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

    //! Returns the dead-letter policy builder.
    TParent& EndCondition() { return Parent_; }

private:
    TParent& Parent_;
};

struct TDeadLetterPolicySettings {
    using TSelf = TDeadLetterPolicySettings;

    TDeadLetterPolicySettings() = default;
    TDeadLetterPolicySettings(const Ydb::Topic::DeadLetterPolicy&);

    //! @fn TSelf& Enabled(const std::optional<bool>& value)
    //! Enables or disables the dead-letter policy.
    FLUENT_SETTING_OPTIONAL(bool, Enabled);
    //! @fn TSelf& Condition(const TDeadLetterPolicyConditionSettings& value)
    //! Sets the condition that triggers the dead-letter action.
    FLUENT_SETTING(TDeadLetterPolicyConditionSettings, Condition);
    //! @fn TSelf& Action(const EDeadLetterAction& value)
    //! Selects whether to delete or move messages that meet the condition.
    FLUENT_SETTING_DEFAULT(EDeadLetterAction, Action, EDeadLetterAction::Unspecified);
    //! @fn TSelf& DeadLetterQueue(const std::optional<std::string>& value)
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

    //! Starts configuring the processing-attempt threshold.
    TDeadLetterPolicyConditionBuilder<TSelf> BeginCondition() {
        return TDeadLetterPolicyConditionBuilder<TSelf>(*this);
    }

    //! Selects deletion when a message reaches the dead-letter threshold.
    TSelf& DeleteAction() {
        Parent_.DeadLetterPolicy_.Action_ = EDeadLetterAction::Delete;
        return *this;
    }

    //! Selects moving messages that reach the threshold to the supplied queue.
    TSelf& MoveAction(const std::string& deadLetterQueue) {
        Parent_.DeadLetterPolicy_.Action_ = EDeadLetterAction::Move;
        Parent_.DeadLetterPolicy_.DeadLetterQueue_ = deadLetterQueue;
        return *this;
    }

    //! Returns the parent consumer settings.
    TParent& EndDeadLetterPolicy() { return Parent_; }

private:
    TParent& Parent_;
};

struct TAlterDeadLetterPolicySettings {
    using TSelf = TAlterDeadLetterPolicySettings;

    //! @fn TSelf& Enabled(const std::optional<bool>& value)
    //! Enables or disables the existing dead-letter policy.
    FLUENT_SETTING_OPTIONAL(bool, Enabled);
    //! @fn TSelf& DeadLetterPolicyChanged(const bool& value)
    //! Selects replacement of the move action when changing its destination queue.
    FLUENT_SETTING_DEFAULT(bool, DeadLetterPolicyChanged, false);
    //! @fn TSelf& Action(const std::optional<EDeadLetterAction>& value)
    //! Selects an updated dead-letter action.
    FLUENT_SETTING_OPTIONAL(EDeadLetterAction, Action);
    //! @fn TSelf& Condition(const TDeadLetterPolicyConditionSettings& value)
    //! Changes the condition that triggers the action.
    FLUENT_SETTING(TDeadLetterPolicyConditionSettings, Condition);
    //! @fn TSelf& DeadLetterQueue(const std::optional<std::string>& value)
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

    //! Starts configuring the processing-attempt threshold.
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

    //! Returns the parent consumer settings with the requested policy changes.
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

    //! @fn TSelf& ConsumerName(const std::string& value)
    //! Sets the non-empty name of the consumer.
    FLUENT_SETTING(std::string, ConsumerName);
    //! @fn TSelf& ConsumerType(const EConsumerType& value)
    //! Selects streaming or shared consumption. Defaults to streaming.
    FLUENT_SETTING_DEFAULT(EConsumerType, ConsumerType, EConsumerType::Streaming);
    //! @fn TSelf& Important(const bool& value)
    //! Marks the consumer as important so uncommitted messages are protected from normal retention expiry.
    //! Requires AvailabilityPeriod to be zero.
    FLUENT_SETTING_DEFAULT(bool, Important, false);
    //! @fn TSelf& AvailabilityPeriod(const TDuration& value)
    //! Protects uncommitted messages from retention expiry for at least this duration. A nonzero value requires Important(false).
    FLUENT_SETTING_DEFAULT(TDuration, AvailabilityPeriod, TDuration::Zero());
    //! @fn TSelf& ReadFrom(const TInstant& value)
    //! Skips messages written before the supplied server write timestamp, rounded down to whole seconds.
    FLUENT_SETTING_DEFAULT(TInstant, ReadFrom, TInstant::Zero());

    //! @fn TSelf& AppendSupportedCodecs(const ECodec& value)
    //! Appends a codec this consumer can handle. An empty list disables the compatibility check.
    FLUENT_SETTING_VECTOR(ECodec, SupportedCodecs);

    //! @fn TSelf& KeepMessagesOrder(const std::optional<bool>& value)
    //! Preserves order within each message group for a shared consumer.
    FLUENT_SETTING_OPTIONAL(bool, KeepMessagesOrder);
    //! @fn TSelf& DefaultProcessingTimeout(const std::optional<TDuration>& value)
    //! Sets how long a shared consumer has to process a message before it becomes available for redelivery.
    FLUENT_SETTING_OPTIONAL(TDuration, DefaultProcessingTimeout);
    //! @fn TSelf& ReceiveMessageWaitTime(const std::optional<TDuration>& value)
    //! Sets the default wait time for receiving a message from an empty queue with a shared consumer.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageWaitTime);
    //! @fn TSelf& ReceiveMessageDelay(const std::optional<TDuration>& value)
    //! Sets how long a new message remains invisible to a shared consumer after being written.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageDelay);
    //! @fn TSelf& DeadLetterPolicy(const TDeadLetterPolicySettings& value)
    //! Configures the dead-letter policy for a shared consumer.
    FLUENT_SETTING(TDeadLetterPolicySettings, DeadLetterPolicy)

    //! @fn TSelf& Attributes(const TAttributes& value)
    //! Sets the consumer's attributes.
    FLUENT_SETTING(TAttributes, Attributes);

    //! Sets one consumer attribute.
    TConsumerSettings& AddAttribute(const std::string& key, const std::string& value) {
        Attributes_[key] = value;
        return *this;
    }

    //! Replaces the consumer attribute map.
    TConsumerSettings& SetAttributes(std::map<std::string, std::string>&& attributes) {
        Attributes_ = std::move(attributes);
        return *this;
    }

    //! Replaces the consumer attribute map.
    TConsumerSettings& SetAttributes(const std::map<std::string, std::string>& attributes) {
        Attributes_ = attributes;
        return *this;
    }

    //! Replaces the consumer codec list. An empty list disables the compatibility check.
    TConsumerSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SupportedCodecs_ = std::move(codecs);
        return *this;
    }

    //! Replaces the consumer codec list. An empty list disables the compatibility check.
    TConsumerSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SupportedCodecs_ = codecs;
        return *this;
    }

    //! Sets whether the consumer is important for retention.
    TConsumerSettings& SetImportant(bool isImportant) {
        Important_ = isImportant;
        return *this;
    }

    //! Sets the minimum retention period for uncommitted consumer messages. A nonzero value requires Important(false).
    TConsumerSettings& SetAvailiabilityPeriod(TDuration availabilityPeriod) {
        AvailabilityPeriod_ = availabilityPeriod;
        return *this;
    }

    //! Selects a streaming consumer.
    TConsumerSettings& StreamingConsumerType() {
        ConsumerType_ = EConsumerType::Streaming;
        return *this;
    }

    //! Starts configuring the shared consumer dead-letter policy.
    TDeadLetterPolicyBuilder<TSelf> BeginDeadLetterPolicy() {
        return TDeadLetterPolicyBuilder<TSelf>(*this);
    }

    //! Returns the enclosing topic settings.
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

    //! @fn TSelf& ConsumerName(const std::string& value)
    //! Identifies the consumer to modify.
    FLUENT_SETTING(std::string, ConsumerName);
    //! @fn TSelf& SetImportant(const std::optional<bool>& value)
    //! Sets or clears the consumer's important flag. Clear any availability period when enabling importance.
    FLUENT_SETTING_OPTIONAL(bool, SetImportant);
    //! @fn TSelf& SetAvailabilityPeriod(const std::optional<TDuration>& value)
    //! Sets the minimum retention period for uncommitted messages. Zero resets the override.
    //! For a nonzero period, clear the important flag in the same request if needed.
    FLUENT_SETTING_OPTIONAL(TDuration, SetAvailabilityPeriod);
    //! @fn TSelf& SetReadFrom(const std::optional<TInstant>& value)
    //! Sets the minimum server write timestamp for messages this consumer can read, rounded down to whole seconds.
    FLUENT_SETTING_OPTIONAL(TInstant, SetReadFrom);

    //! @fn TSelf& AppendSetSupportedCodecs(const ECodec& value)
    //! Appends a codec to the replacement list of supported codecs.
    FLUENT_SETTING_OPTIONAL_VECTOR(ECodec, SetSupportedCodecs);

    //! @fn TSelf& AlterAttributes(const TAlterAttributes& value)
    //! Sets consumer attribute changes. An empty value removes the corresponding attribute.
    FLUENT_SETTING(TAlterAttributes, AlterAttributes);

    //! @fn TSelf& DefaultProcessingTimeout(const std::optional<TDuration>& value)
    //! Changes the processing timeout for a shared consumer before messages can be redelivered.
    FLUENT_SETTING_OPTIONAL(TDuration, DefaultProcessingTimeout);
    //! @fn TSelf& ReceiveMessageWaitTime(const std::optional<TDuration>& value)
    //! Changes the default wait time for an empty queue with a shared consumer.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageWaitTime);
    //! @fn TSelf& ReceiveMessageDelay(const std::optional<TDuration>& value)
    //! Changes how long new messages stay invisible to a shared consumer. Zero enables immediate delivery.
    FLUENT_SETTING_OPTIONAL(TDuration, ReceiveMessageDelay);
    //! @fn TSelf& DeadLetterPolicy(const TAlterDeadLetterPolicySettings& value)
    //! Changes the dead-letter policy for a shared consumer.
    FLUENT_SETTING(TAlterDeadLetterPolicySettings, DeadLetterPolicy);

    //! Starts configuring consumer attribute changes.
    TAlterConsumerAttributesBuilder BeginAlterAttributes() {
        return TAlterConsumerAttributesBuilder(*this);
    }

    //! Sets the replacement list of supported consumer codecs. An empty list keeps the current list.
    TAlterConsumerSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SetSupportedCodecs_ = std::move(codecs);
        return *this;
    }

    //! Sets the replacement list of supported consumer codecs. An empty list keeps the current list.
    TAlterConsumerSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SetSupportedCodecs_ = codecs;
        return *this;
    }

    //! Changes the minimum retention period for uncommitted messages. Zero resets the override.
    //! For a nonzero period, clear the important flag in the same request if needed.
    TAlterConsumerSettings& SetAvailabilityPeriod(TDuration availabilityPeriod) {
        SetAvailabilityPeriod_ = availabilityPeriod;
        return *this;
    }

    //! Starts configuring changes to the shared consumer dead-letter policy.
    TAlterDeadLetterPolicyBuilder<TSelf> BeginAlterDeadLetterPolicy() {
        return TAlterDeadLetterPolicyBuilder<TSelf>(*this);
    }

    //! Returns the enclosing settings for altering the topic.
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

    //! @fn TSelf& PartitioningSettings(const TPartitioningSettings& value)
    //! Sets the active partition bounds and automatic partitioning strategy.
    FLUENT_SETTING(TPartitioningSettings, PartitioningSettings);

    //! @fn TSelf& RetentionPeriod(const TDuration& value)
    //! Sets the time-based retention period. The SDK default is 24 hours.
    //! A nonzero RetentionStorageMb selects size-based retention instead.
    FLUENT_SETTING_DEFAULT(TDuration, RetentionPeriod, TDuration::Hours(24));

    //! @fn TSelf& AppendSupportedCodecs(const ECodec& value)
    //! Appends a codec writers may use. An empty list disables codec validation.
    FLUENT_SETTING_VECTOR(ECodec, SupportedCodecs);

    //! @fn TSelf& RetentionStorageMb(const uint64_t& value)
    //! Sets a storage retention limit per partition in MB. A nonzero value takes precedence over RetentionPeriod.
    //! Zero selects time-based retention.
    FLUENT_SETTING_DEFAULT(uint64_t, RetentionStorageMb, 0);
    //! @fn TSelf& ContentBasedDeduplication(const bool& value)
    //! Enables payload-based deduplication for SQS FIFO sends that omit a deduplication ID.
    //! Native write sessions deduplicate by producer ID and sequence number when enabled in the session.
    FLUENT_SETTING_DEFAULT(bool, ContentBasedDeduplication, false);
    //! @fn TSelf& MeteringMode(const EMeteringMode& value)
    //! Selects how usage is metered for a topic in a serverless database.
    FLUENT_SETTING_DEFAULT(EMeteringMode, MeteringMode, EMeteringMode::Unspecified);

    //! @fn TSelf& PartitionWriteSpeedBytesPerSecond(const uint64_t& value)
    //! Sets the write rate per partition in bytes per second.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteSpeedBytesPerSecond, 0);
    //! @fn TSelf& PartitionWriteBurstBytes(const uint64_t& value)
    //! Sets the allowed write burst per partition in bytes.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteBurstBytes, 0);
    //! @fn TSelf& PartitionWriteSpeedMessagesPerSecond(const uint64_t& value)
    //! Sets the write rate per partition in messages per second.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteSpeedMessagesPerSecond, 0);
    //! @fn TSelf& PartitionWriteBurstMessages(const uint64_t& value)
    //! Sets the allowed write burst per partition in messages.
    FLUENT_SETTING_DEFAULT(uint64_t, PartitionWriteBurstMessages, 0);

    //! @fn TSelf& AppendConsumers(const TConsumerSettings<TCreateTopicSettings>& value)
    //! Appends a consumer to create with the topic.
    FLUENT_SETTING_VECTOR(TConsumerSettings<TCreateTopicSettings>, Consumers);

    //! @fn TSelf& Attributes(const TAttributes& value)
    //! Sets the topic's attributes.
    FLUENT_SETTING(TAttributes, Attributes);

    //! @fn TSelf& MetricsLevel(const std::optional<EMetricsLevel>& value)
    //! Overrides the database's topic metrics level for this topic.
    FLUENT_SETTING_OPTIONAL(EMetricsLevel, MetricsLevel);

    //! Sets the codecs topic writers can use. An empty list disables codec validation.
    TCreateTopicSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SupportedCodecs_ = std::move(codecs);
        return *this;
    }

    //! Sets the codecs topic writers can use. An empty list disables codec validation.
    TCreateTopicSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SupportedCodecs_ = codecs;
        return *this;
    }

    //! Adds settings for a new shared consumer and returns them for configuration.
    TConsumerSettings<TCreateTopicSettings>& BeginAddSharedConsumer() {
        return BeginAddConsumer(EConsumerType::Shared);
    }

    //! Adds settings for a new streaming consumer and returns them for configuration.
    TConsumerSettings<TCreateTopicSettings>& BeginAddStreamingConsumer() {
        return BeginAddConsumer(EConsumerType::Streaming);
    }

    //! Adds settings for a new consumer of the selected type and returns them for configuration.
    TConsumerSettings<TCreateTopicSettings>& BeginAddConsumer(EConsumerType consumerType = EConsumerType::Streaming) {
        Consumers_.push_back({*this});
        Consumers_.back().ConsumerType(consumerType);
        return Consumers_.back();
    }

    //! Adds settings for a new shared consumer and returns them for configuration.
    TConsumerSettings<TCreateTopicSettings>& BeginAddSharedConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Shared);
    }

    //! Adds settings for a new streaming consumer and returns them for configuration.
    TConsumerSettings<TCreateTopicSettings>& BeginAddStreamingConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Streaming);
    }

    //! Adds settings for a new consumer of the selected type and returns them for configuration.
    TConsumerSettings<TCreateTopicSettings>& BeginAddConsumer(const std::string& name, EConsumerType consumerType = EConsumerType::Streaming) {
        Consumers_.push_back({*this, name});
        Consumers_.back().ConsumerType(consumerType);
        return Consumers_.back();
    }

    //! Sets one topic attribute.
    TCreateTopicSettings& AddAttribute(const std::string& key, const std::string& value) {
        Attributes_[key] = value;
        return *this;
    }

    //! Replaces the topic attribute map.
    TCreateTopicSettings& SetAttributes(std::map<std::string, std::string>&& attributes) {
        Attributes_ = std::move(attributes);
        return *this;
    }

    //! Replaces the topic attribute map.
    TCreateTopicSettings& SetAttributes(const std::map<std::string, std::string>& attributes) {
        Attributes_ = attributes;
        return *this;
    }

    //! Sets active partition bounds and the automatic partitioning policy.
    TCreateTopicSettings& PartitioningSettings(ui64 minActivePartitions, ui64 maxActivePartitions, TAutoPartitioningSettings autoPartitioningSettings = {}) {
        PartitioningSettings_ = TPartitioningSettings(minActivePartitions, maxActivePartitions, autoPartitioningSettings);
        return *this;
    }

    //! Starts configuring partition bounds and automatic scaling for the new topic.
    TPartitioningSettingsBuilder BeginConfigurePartitioningSettings();
};

//! Configures split and merge policy while creating a topic.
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

    //! Returns the enclosing partitioning settings builder.
    TPartitioningSettingsBuilder& EndConfigureAutoPartitioningSettings() {
        return Parent_;
    }

private:
    TPartitioningSettingsBuilder& Parent_;
    TAutoPartitioningSettings& Settings_;
};

//! Configures active partition bounds and scaling while creating a topic.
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

    //! Starts configuring automatic partitioning for the new topic.
    TAutoPartitioningSettingsBuilder BeginConfigureAutoPartitioningSettings() {
        return {*this, Parent_.PartitioningSettings_.AutoPartitioningSettings_};
    }

    //! Returns the enclosing topic settings.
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

    //! @fn TSelf& SetRetentionPeriod(const std::optional<TDuration>& value)
    //! Changes the time-based retention period. A nonzero storage limit takes precedence.
    FLUENT_SETTING_OPTIONAL(TDuration, SetRetentionPeriod);
    //! @fn TSelf& SetContentBasedDeduplication(const std::optional<bool>& value)
    //! Controls payload-based deduplication for SQS FIFO sends that omit a deduplication ID.
    FLUENT_SETTING_OPTIONAL(bool, SetContentBasedDeduplication);

    //! @fn TSelf& AppendSetSupportedCodecs(const ECodec& value)
    //! Appends a codec to the replacement list of codecs writers may use.
    FLUENT_SETTING_OPTIONAL_VECTOR(ECodec, SetSupportedCodecs);

    //! @fn TSelf& SetRetentionStorageMb(const std::optional<uint64_t>& value)
    //! Changes the storage retention limit per partition in MB. A nonzero value takes precedence over time-based retention.
    //! Zero selects time-based retention.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetRetentionStorageMb);

    //! @fn TSelf& SetPartitionWriteSpeedBytesPerSecond(const std::optional<uint64_t>& value)
    //! Changes the write rate per partition in bytes per second.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteSpeedBytesPerSecond);
    //! @fn TSelf& SetPartitionWriteBurstBytes(const std::optional<uint64_t>& value)
    //! Changes the allowed write burst per partition in bytes.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteBurstBytes);
    //! @fn TSelf& SetPartitionWriteSpeedMessagesPerSecond(const std::optional<uint64_t>& value)
    //! Changes the write rate per partition in messages per second.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteSpeedMessagesPerSecond);
    //! @fn TSelf& SetPartitionWriteBurstMessages(const std::optional<uint64_t>& value)
    //! Changes the allowed write burst per partition in messages.
    FLUENT_SETTING_OPTIONAL(uint64_t, SetPartitionWriteBurstMessages);

    //! @fn TSelf& SetMeteringMode(const std::optional<EMeteringMode>& value)
    //! Changes how usage is metered for a topic in a serverless database.
    FLUENT_SETTING_OPTIONAL(EMeteringMode, SetMeteringMode);

    //! @fn TSelf& AppendAddConsumers(const TConsumerSettings<TAlterTopicSettings>& value)
    //! Appends a consumer to create.
    FLUENT_SETTING_VECTOR(TConsumerSettings<TAlterTopicSettings>, AddConsumers);
    //! @fn TSelf& AppendDropConsumers(const std::string& value)
    //! Appends the name of a consumer to remove.
    FLUENT_SETTING_VECTOR(std::string, DropConsumers);
    //! @fn TSelf& AppendAlterConsumers(const TAlterConsumerSettings& value)
    //! Appends changes to an existing consumer.
    FLUENT_SETTING_VECTOR(TAlterConsumerSettings, AlterConsumers);

    //! @fn TSelf& AlterAttributes(const TAlterAttributes& value)
    //! Sets topic attribute changes. An empty value removes the corresponding attribute.
    FLUENT_SETTING(TAlterAttributes, AlterAttributes);

    //! Starts configuring topic attribute changes.
    TAlterTopicAttributesBuilder BeginAlterAttributes() {
        return TAlterTopicAttributesBuilder(*this);
    }

    //! Sets the replacement list of codecs topic writers can use. An empty list keeps the current list.
    TAlterTopicSettings& SetSupportedCodecs(std::vector<ECodec>&& codecs) {
        SetSupportedCodecs_ = std::move(codecs);
        return *this;
    }

    //! Sets the replacement list of codecs topic writers can use. An empty list keeps the current list.
    TAlterTopicSettings& SetSupportedCodecs(const std::vector<ECodec>& codecs) {
        SetSupportedCodecs_ = codecs;
        return *this;
    }

    //! Adds settings for a new shared consumer and returns them for configuration.
    TConsumerSettings<TAlterTopicSettings>& BeginAddSharedConsumer() {
        return BeginAddConsumer(EConsumerType::Shared);
    }

    //! Adds settings for a new streaming consumer and returns them for configuration.
    TConsumerSettings<TAlterTopicSettings>& BeginAddStreamingConsumer() {
        return BeginAddConsumer(EConsumerType::Streaming);
    }

    //! Adds settings for a new consumer of the selected type and returns them for configuration.
    TConsumerSettings<TAlterTopicSettings>& BeginAddConsumer(EConsumerType consumerType = EConsumerType::Streaming) {
        AddConsumers_.push_back({*this});
        AddConsumers_.back().ConsumerType(consumerType);
        return AddConsumers_.back();
    }

    //! Adds settings for a new shared consumer and returns them for configuration.
    TConsumerSettings<TAlterTopicSettings>& BeginAddSharedConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Shared);
    }

    //! Adds settings for a new streaming consumer and returns them for configuration.
    TConsumerSettings<TAlterTopicSettings>& BeginAddStreamingConsumer(const std::string& name) {
        return BeginAddConsumer(name, EConsumerType::Streaming);
    }

    //! Adds settings for a new consumer of the selected type and returns them for configuration.
    TConsumerSettings<TAlterTopicSettings>& BeginAddConsumer(const std::string& name, EConsumerType consumerType = EConsumerType::Streaming) {
        AddConsumers_.push_back({*this, name});
        AddConsumers_.back().ConsumerType(consumerType);
        return AddConsumers_.back();
    }

    //! Adds changes to an existing consumer and returns the settings for those changes.
    TAlterConsumerSettings& BeginAlterConsumer() {
        AlterConsumers_.push_back({*this});
        return AlterConsumers_.back();
    }

    //! Adds changes to an existing consumer and returns the settings for those changes.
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

    //! @fn TSelf& IncludeStats(const bool& value)
    //! Includes topic and partition statistics.
    FLUENT_SETTING_DEFAULT(bool, IncludeStats, false);

    //! @fn TSelf& IncludeLocation(const bool& value)
    //! Includes the location of each partition.
    FLUENT_SETTING_DEFAULT(bool, IncludeLocation, false);
};

//! Selects additional information to retrieve alongside the consumer configuration.
struct TDescribeConsumerSettings : public TOperationRequestSettings<TDescribeConsumerSettings> {
    using TSelf = TDescribeConsumerSettings;

    //! @fn TSelf& IncludeStats(const bool& value)
    //! Includes consumer statistics and partition-level statistics.
    FLUENT_SETTING_DEFAULT(bool, IncludeStats, false);

    //! @fn TSelf& IncludeLocation(const bool& value)
    //! Includes the location of each partition.
    FLUENT_SETTING_DEFAULT(bool, IncludeLocation, false);
};

//! Selects additional information to retrieve for a single partition.
struct TDescribePartitionSettings: public TOperationRequestSettings<TDescribePartitionSettings> {
    using TSelf = TDescribePartitionSettings;

    //! @fn TSelf& IncludeStats(const bool& value)
    //! Includes partition statistics such as the offset range and storage size.
    FLUENT_SETTING_DEFAULT(bool, IncludeStats, false);

    //! @fn TSelf& IncludeLocation(const bool& value)
    //! Includes the partition's location.
    FLUENT_SETTING_DEFAULT(bool, IncludeLocation, false);
};

//! Request settings for committing a consumer offset.
struct TCommitOffsetSettings : public TOperationRequestSettings<TCommitOffsetSettings> {
    //! @fn TSelf& ReadSessionId(const std::optional<std::string>& value)
    //! Associates the commit with the server-assigned read session ID for the partition.
    //! Use DescribeConsumer() with IncludeStats(true) and read the ID from TPartitionConsumerStats::GetReadSessionId().
    //! When consuming messages through IReadSession, use the message or event's Commit() method.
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
    //! The server rounds writtenAt down to whole seconds by default. With
    //! EnableSkipMessagesWithObsoleteTimestamp disabled, it uses millisecond precision.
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
