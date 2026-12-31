#include "dst_cdc_creation.h"
#include "dst_creator.h"
#include "private_events.h"
#include "target_cdc.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

void CopyTopicSetup(const NKikimrPQ::TPQTabletConfig& source, NKikimrPQ::TPQTabletConfig& destination) {
    *destination.MutableConsumers() = source.GetConsumers();
    if (source.HasMetricsLevel()) {
        destination.SetMetricsLevel(source.GetMetricsLevel());
    } else {
        destination.ClearMetricsLevel();
    }

    const auto& from = source.GetPartitionConfig();
    auto& to = *destination.MutablePartitionConfig();
    *to.MutableReadQuota() = from.GetReadQuota();
    if (from.HasWriteSpeedInBytesPerSecond()) {
        to.SetWriteSpeedInBytesPerSecond(from.GetWriteSpeedInBytesPerSecond());
    }
    if (from.HasBurstSize()) {
        to.SetBurstSize(from.GetBurstSize());
    }
    if (from.HasWriteSpeedInMessagesPerSecond()) {
        to.SetWriteSpeedInMessagesPerSecond(from.GetWriteSpeedInMessagesPerSecond());
    }
    if (from.HasBurstSizeInMessages()) {
        to.SetBurstSizeInMessages(from.GetBurstSizeInMessages());
    }
    if (from.HasStorageLimitBytes()) {
        to.SetStorageLimitBytes(from.GetStorageLimitBytes());
    } else {
        to.ClearStorageLimitBytes();
    }
}

void AddPathVersionCondition(NKikimrSchemeOp::TModifyScheme& tx, const TPathId& pathId, ui64 version) {
    auto& condition = *tx.AddApplyIf();
    condition.SetPathId(pathId.LocalPathId);
    condition.SetPathVersion(version);
}

} // anonymous namespace

bool TCdcCreation::MatchesSource(const NYdb::NTable::TTableDescription& table,
        const Ydb::Table::ChangefeedDescription& expected) const
{
    const auto& feeds = table.GetChangefeedDescriptions();
    const auto feed = FindIf(feeds, [&](const auto& item) { return item.GetName() == expected.name(); });
    if (feed == feeds.end()) {
        return false;
    }

    Ydb::Table::ChangefeedDescription actual;
    feed->SerializeTo(actual);
    return google::protobuf::util::MessageDifferencer::Equivalent(expected, actual);
}

bool TCdcCreation::SupportsPartitions(const NYdb::NTopic::TTopicDescription& topic) {
    const auto& partitions = topic.GetPartitions();
    if (partitions.empty()
        || topic.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
            != NYdb::NTopic::EAutoPartitioningStrategy::Disabled)
    {
        return false;
    }

    THashSet<ui64> ids;
    for (const auto& partition : partitions) {
        const bool activeUnsplit = partition.GetActive()
            && partition.GetParentPartitionIds().empty()
            && partition.GetChildPartitionIds().empty();
        const auto id = partition.GetPartitionId();
        if (!activeUnsplit || id >= partitions.size() || !ids.insert(id).second) {
            return false;
        }
    }
    return true;
}

bool TCdcCreation::Prepare(const NYdb::NTopic::TTopicDescription& topic,
        const Ydb::Table::ChangefeedDescription& source, TString& error)
{
    if (!TTargetCdcTopic::CanMirror(source) || source.state() == Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN) {
        error = "CDC mirroring requires a user Enabled/Disabled stream without schema changes or timestamps";
        return false;
    }

    Ydb::StatusIds::StatusCode status;
    if (!FillChangefeedDescription(*Definition.MutableStreamDescription(), source, status, error)) {
        return false;
    }
    Definition.MutableStreamDescription()->SetState(NKikimrSchemeOp::ECdcStreamStateDisabled);

    const auto marker = topic.GetAttributes().find("_ydb_replication_consumer");
    if (Settings.Consumer.empty() || marker == topic.GetAttributes().end()
        || !EqualToOneOf(marker->second, Settings.Consumer, "shared/" + Settings.Consumer))
    {
        error = "CDC source consumer marker does not match the replication consumer";
        return false;
    }

    const bool registered = AnyOf(topic.GetConsumers(), [&](const auto& value) {
        return value.GetConsumerName() == marker->second
            && (value.GetImportant() || value.GetAvailabilityPeriod() > TDuration::Zero());
    });
    if (!registered) {
        error = "CDC source consumer must be registered before destination creation";
        return false;
    }

    Definition.SetTopicPartitions(topic.GetPartitions().size());
    ActivateOnDetach = source.state() == Ydb::Table::ChangefeedDescription::STATE_ENABLED;
    return true;
}

bool TCdcCreation::SetTopicSetup(const NKikimrPQ::TPQTabletConfig& config, TString& error) {
    Definition.SetRetentionPeriodSeconds(config.GetPartitionConfig().GetLifetimeSeconds());
    Topic.SetReplicationSourceConsumer(Settings.Consumer);
    CopyTopicSetup(config, Topic);
    if (AnyOf(Topic.GetConsumers(), [](const auto& consumer) {
        return consumer.GetMetricsLevel() || !consumer.GetMonitoringProjectId().empty();
    })) {
        error = "CDC consumer monitoring overrides cannot be migrated yet";
        return false;
    }
    return true;
}

bool TCdcCreation::CheckTable(const NKikimrScheme::TEvDescribeSchemeResult& record,
        const TPathId& replicationPathId, ui64 schemeShardId, EConsistencyLevel consistency, TString& owner, TString& error)
{
    const auto& desc = record.GetPathDescription();
    const auto& self = desc.GetSelf();
    const TPathId id(self.GetSchemeshardId(), self.GetPathId());
    const auto& config = desc.GetTable().GetReplicationConfig();

    const bool expectedTable = desc.HasTable() && Settings.TablePathId && id == Settings.TablePathId;
    const bool ownedReplica = replicationPathId && config.HasOwnerPathId()
        && TPathId::FromProto(config.GetOwnerPathId()) == replicationPathId;
    if (!expectedTable || id.OwnerId != schemeShardId || !ownedReplica) {
        error = "CDC destination must be the owned replica table";
        return false;
    }

    using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
    if (EqualToOneOf(config.GetImportState(), TConfig::WAITING_IMPORT, TConfig::IMPORTING)) {
        error = "CDC destination table import is not complete";
        return false;
    }

    if (!CheckReplicationConfig(config, EReplicationMode::ReadOnly, consistency, error)) {
        return false;
    }

    if (Definition.HasTableName() && Definition.GetTableName() != self.GetName()) {
        error = "CDC parent name changed";
        return false;
    }
    TableVersion = self.GetPathVersion();
    TablePartitionCount = desc.GetTable().GetPartitionCount();
    owner = self.GetOwner();
    TablePath = record.GetPath();
    Definition.SetTableName(self.GetName());
    return true;
}

bool TCdcCreation::CheckStream(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error, ECdcCreateFailure& failure)
{
    const auto& desc = record.GetPathDescription();
    const auto& self = desc.GetSelf();
    const TPathId id(self.GetSchemeshardId(), self.GetPathId());
    const bool belongsToTable = self.GetParentPathId() == Settings.TablePathId.LocalPathId
        && id.OwnerId == schemeShardId;
    const bool expectedStream = desc.HasCdcStreamDescription() && (!Settings.StreamPathId || id == Settings.StreamPathId);
    if (!belongsToTable || !expectedStream) {
        error = "CDC destination stream identity changed";
        return false;
    }

    if (self.GetOwner() != owner || !self.GetACL().empty()) {
        error = "CDC destination requires inherited owner and ACL";
        return false;
    }

    Ydb::Table::ChangefeedDescription expected, actual;
    FillChangefeedDescription(expected, Definition.GetStreamDescription());
    FillChangefeedDescription(actual, desc.GetCdcStreamDescription());
    NeedsDisable = Switchover && actual.state() == Ydb::Table::ChangefeedDescription::STATE_ENABLED;
    if (NeedsDisable) {
        expected.set_state(Ydb::Table::ChangefeedDescription::STATE_ENABLED);
    }
    if (!google::protobuf::util::MessageDifferencer::Equivalent(expected, actual)) {
        error = "CDC destination stream configuration changed";
        if (Switchover && !Settings.StreamPathId && !Settings.TopicPathId) {
            failure = ECdcCreateFailure::IncompatibleStream;
        }
        return false;
    }

    if (!AttachExisting && InitialCreateTxId
        && (self.GetCreateTxId() != InitialCreateTxId || self.GetVersion().GetCdcStreamVersion() != 1))
    {
        error = "CDC stream was not created by the saved creation request";
        return false;
    }
    Settings.StreamPathId = id;
    return true;
}

bool TCdcCreation::CheckTopic(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error, ECdcCreateFailure& failure)
{
    const auto& desc = record.GetPathDescription();
    const auto& self = desc.GetSelf();
    const TPathId id(self.GetSchemeshardId(), self.GetPathId());
    const auto& topic = desc.GetPersQueueGroup();
    const auto& config = topic.GetPQTabletConfig();
    const bool belongsToStream = self.GetParentPathId() == Settings.StreamPathId.LocalPathId
        && id.OwnerId == schemeShardId;
    const bool expectedTopic = desc.HasPersQueueGroup() && (!Settings.TopicPathId || id == Settings.TopicPathId);
    if (!belongsToStream || !expectedTopic) {
        error = "CDC destination topic identity changed";
        return false;
    }

    if (self.GetOwner() != owner || !self.GetACL().empty()) {
        error = "CDC destination requires inherited owner and ACL";
        return false;
    }
    if (config.GetPartitionConfig().HasMirrorFrom()) {
        error = "CDC destination topic configuration changed";
        return false;
    }

    const auto incompatible = [&](const char* reason) {
        // The feed still publishes locally or should stay disabled after promotion.
        if (Switchover && (NeedsDisable || !ActivateOnDetach)) {
            failure = ECdcCreateFailure::IncompatibleStream;
        }
        error = reason;
        return false;
    };

    if (std::cmp_not_equal(config.GetPartitionConfig().GetLifetimeSeconds(), Definition.GetRetentionPeriodSeconds())
        || topic.GetTotalGroupCount() != Definition.GetTopicPartitions())
    {
        return incompatible("CDC destination topic configuration changed");
    }
    THashSet<ui32> partitionIds;
    if (config.GetPartitionStrategy().GetPartitionStrategyType() != NKikimrPQ::TPQTabletConfig::DISABLED
        || topic.PartitionsSize() != topic.GetTotalGroupCount())
    {
        return incompatible("CDC destination partition layout changed");
    }
    for (const auto& partition : topic.GetPartitions()) {
        const bool activeUnsplit = partition.GetStatus() == NKikimrPQ::Active
            && !partition.ParentPartitionIdsSize() && !partition.ChildPartitionIdsSize();
        const auto partitionId = partition.GetPartitionId();
        if (!activeUnsplit || partitionId >= topic.GetTotalGroupCount() || !partitionIds.insert(partitionId).second) {
            return incompatible("CDC destination partition layout changed");
        }
    }
    Settings.TopicPathId = id;

    if (!AttachExisting && InitialCreateTxId && self.GetCreateTxId() != InitialCreateTxId) {
        error = "CDC topic was not created by the saved creation request";
        return false;
    }
    NeedsTopicSetup = config.GetReplicationSourceConsumer().empty();
    if (!AttachExisting && NeedsTopicSetup) {
        if (self.GetVersion().GetPQVersion() != 1 || config.ConsumersSize()) {
            error = "CDC destination changed before initial topic setup";
            return false;
        }
        return true;
    }

    if (config.GetPartitionConfig().GetStorageLimitBytes() != Topic.GetPartitionConfig().GetStorageLimitBytes()) {
        return incompatible("CDC destination topic storage limit changed");
    }

    if (AttachExisting) {
        // A previous promotion may have left the managed topic marker in place.
        // The table owner fences the new mirror and MirrorFrom carries its consumer.
        return true;
    }

    // The first ALTER attaches the topic. Later consumer changes can advance its version.
    if (config.GetReplicationSourceConsumer() != Settings.Consumer
        || self.GetVersion().GetPQVersion() < 2)
    {
        error = "CDC destination registration changed or was not applied";
        return false;
    }

    return true;
}

void TCdcCreation::FillTopicSetup(NKikimrSchemeOp::TModifyScheme& tx,
        const NKikimrScheme::TEvDescribeSchemeResult& record) const
{
    tx.Clear();
    tx.SetWorkingDir(TString(ExtractParent(record.GetPath())));
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterPersQueueGroup);
    auto& alter = *tx.MutableAlterPersQueueGroup();
    alter.SetName(record.GetPathDescription().GetSelf().GetName());
    alter.SetPathId(Settings.TopicPathId.LocalPathId);
    auto& config = *alter.MutablePQTabletConfig();
    config = record.GetPathDescription().GetPersQueueGroup().GetPQTabletConfig();
    config.ClearPartitionKeySchema();
    config.SetReplicationSourceConsumer(Settings.Consumer);
    if (!AttachExisting) {
        CopyTopicSetup(Topic, config);
    }

    AddPathVersionCondition(tx, Settings.TopicPathId, record.GetPathDescription().GetSelf().GetPathVersion());
    AddPathVersionCondition(tx, Settings.TablePathId, TableVersion);
}

void TCdcCreation::FillDisable(NKikimrSchemeOp::TModifyScheme& tx, ui64 topicVersion) const {
    tx.Clear();
    tx.SetWorkingDir(TString(ExtractParent(TablePath)));
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterCdcStream);
    auto& alter = *tx.MutableAlterCdcStream();
    alter.SetTableName(Definition.GetTableName());
    alter.SetStreamName(Definition.GetStreamDescription().GetName());
    alter.MutableDisable();

    AddPathVersionCondition(tx, Settings.TopicPathId, topicVersion);
    AddPathVersionCondition(tx, Settings.TablePathId, TableVersion);
}

void TCdcCreation::FillCreate(NKikimrSchemeOp::TModifyScheme& tx) const {
    tx.Clear();
    tx.SetWorkingDir(TString(ExtractParent(TablePath)));
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateCdcStream);
    auto& stream = *tx.MutableCreateCdcStream();
    stream = Definition;
    // Inherit the table's split boundaries, including for non-numeric keys.
    stream.ClearTopicPartitions();

    AddPathVersionCondition(tx, Settings.TablePathId, TableVersion);
}

}
