#include "dst_cdc_creator.h"
#include "dst_creator.h"
#include "target_cdc.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

void CopyTopicSetup(const NKikimrPQ::TPQTabletConfig& source, NKikimrPQ::TPQTabletConfig& destination) {
    *destination.MutableConsumers() = source.GetConsumers();

    const auto& from = source.GetPartitionConfig();
    auto& to = *destination.MutablePartitionConfig();
    *to.MutableReadQuota() = from.GetReadQuota();
    if (from.HasStorageLimitBytes()) {
        to.SetStorageLimitBytes(from.GetStorageLimitBytes());
    } else {
        to.ClearStorageLimitBytes();
    }
}

} // anonymous namespace

bool TCdcCreation::RememberRefusal(const NKikimrSchemeOp::TModifyScheme& proposal,
        NKikimrScheme::EStatus status, const TString& reason) {
    const bool createRejected = proposal.HasCreateCdcStream() && EqualToOneOf(status,
        NKikimrScheme::StatusPathDoesNotExist, NKikimrScheme::StatusPathIsNotDirectory,
        NKikimrScheme::StatusSchemeError, NKikimrScheme::StatusNameConflict,
        NKikimrScheme::StatusInvalidParameter, NKikimrScheme::StatusReadOnly,
        NKikimrScheme::StatusAccessDenied, NKikimrScheme::StatusQuotaExceeded,
        NKikimrScheme::StatusResourceExhausted);
    if (status != NKikimrScheme::StatusPreconditionFailed && !createRejected) {
        return false;
    }
    Refusal = TRefusal{proposal, status, reason};
    return true;
}

bool TCdcCreation::MatchesSource(const NYdb::NTable::TTableDescription& table) const {
    const auto& expected = Settings.SourceStream;
    const auto& feeds = table.GetChangefeedDescriptions();
    const auto feed = FindIf(feeds, [&](const auto& item) { return item.GetName() == expected.name(); });
    if (feed == feeds.end()) {
        return false;
    }

    Ydb::Table::ChangefeedDescription actual;
    feed->SerializeTo(actual);
    return google::protobuf::util::MessageDifferencer::Equivalent(expected, actual);
}

bool TCdcCreation::Prepare(const NYdb::NTopic::TTopicDescription& topic, TString& error) {
    const auto& source = Settings.SourceStream;
    if (!EqualToOneOf(source.state(), Ydb::Table::ChangefeedDescription::STATE_ENABLED,
            Ydb::Table::ChangefeedDescription::STATE_DISABLED)
        || source.name().empty() || source.name().find('/') != TString::npos
        || !TTargetCdcTopic::IsUserStream(source)
        || source.schema_changes() || source.virtual_timestamps()
        || source.has_resolved_timestamps_interval())
    {
        error = "CDC mirroring requires a user Enabled/Disabled stream without schema changes or timestamps";
        return false;
    }

    Ydb::StatusIds::StatusCode status;
    if (!FillChangefeedDescription(*Definition.MutableStreamDescription(), source, status, error)) {
        return false;
    }
    Definition.MutableStreamDescription()->SetState(NKikimrSchemeOp::ECdcStreamStateDisabled);

    const auto marker = topic.GetAttributes().find("_ydb_replication_consumer");
    const bool registered = !Settings.Consumer.empty() && marker != topic.GetAttributes().end()
        && (marker->second == Settings.Consumer || marker->second == "shared/" + Settings.Consumer)
        && AnyOf(topic.GetConsumers(), [&](const auto& value) {
            return value.GetConsumerName() == marker->second && value.GetImportant();
        });
    if (!registered)
    {
        error = "CDC source consumer must be registered before destination creation";
        return false;
    }

    const auto& partitions = topic.GetPartitions();
    THashSet<ui64> ids;
    if (partitions.empty()
        || topic.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
            != NYdb::NTopic::EAutoPartitioningStrategy::Disabled)
    {
        error = "CDC mirroring requires fixed nonempty source partitions";
        return false;
    }
    for (const auto& partition : partitions) {
        if (!partition.GetActive() || partition.GetPartitionId() >= partitions.size()
            || !partition.GetParentPartitionIds().empty() || !partition.GetChildPartitionIds().empty()
            || !ids.insert(partition.GetPartitionId()).second)
        {
            error = "CDC mirroring requires unsplit contiguous source partitions";
            return false;
        }
    }

    Definition.SetTopicPartitions(partitions.size());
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

    const bool ownedReplica = config.HasOwnerPathId() && TPathId::FromProto(config.GetOwnerPathId()) == replicationPathId
        && config.GetImportState() != NKikimrSchemeOp::TTableReplicationConfig::WAITING_IMPORT
        && CheckReplicationConfig(config, EReplicationMode::ReadOnly, consistency, error);
    if (!replicationPathId || !Settings.TablePathId || id != Settings.TablePathId
        || id.OwnerId != schemeShardId || !desc.HasTable() || !ownedReplica)
    {
        error = "CDC destination must be the owned read-only table with the configured consistency level";
        return false;
    }

    if (Definition.HasTableName() && Definition.GetTableName() != self.GetName()) {
        error = "CDC parent name changed";
        return false;
    }
    Settings.StreamPathId = {};
    Settings.TopicPathId = {};

    TableVersion = self.GetPathVersion();
    TablePartitionCount = desc.GetTable().GetPartitionCount();
    owner = self.GetOwner();
    TablePath = record.GetPath();
    Definition.SetTableName(self.GetName());
    return true;
}

bool TCdcCreation::CheckStream(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error)
{
    const auto& desc = record.GetPathDescription();
    const auto& self = desc.GetSelf();
    const TPathId id(self.GetSchemeshardId(), self.GetPathId());
    Ydb::Table::ChangefeedDescription expected, actual;
    FillChangefeedDescription(expected, Definition.GetStreamDescription());
    FillChangefeedDescription(actual, desc.GetCdcStreamDescription());
    if (!desc.HasCdcStreamDescription() || self.GetParentPathId() != Settings.TablePathId.LocalPathId
        || id.OwnerId != schemeShardId
        || (Settings.StreamPathId && id != Settings.StreamPathId)
        || !google::protobuf::util::MessageDifferencer::Equivalent(expected, actual))
    {
        error = "CDC destination stream identity or configuration changed";
        return false;
    }
    if (self.GetOwner() != owner || !self.GetACL().empty()) {
        error = "CDC destination requires inherited owner and ACL";
        return false;
    }
    if (InitialCreateTxId
        && (self.GetCreateTxId() != InitialCreateTxId || self.GetVersion().GetCdcStreamVersion() != 1))
    {
        error = "CDC stream was not created by the saved creation request";
        return false;
    }
    Settings.StreamPathId = id;
    return true;
}

bool TCdcCreation::CheckTopic(const NKikimrScheme::TEvDescribeSchemeResult& record, ui64 schemeShardId,
        const TString& owner, TString& error)
{
    const auto& desc = record.GetPathDescription();
    const auto& self = desc.GetSelf();
    const TPathId id(self.GetSchemeshardId(), self.GetPathId());
    const auto& topic = desc.GetPersQueueGroup();
    const auto& config = topic.GetPQTabletConfig();
    if (!desc.HasPersQueueGroup() || self.GetParentPathId() != Settings.StreamPathId.LocalPathId
        || id.OwnerId != schemeShardId
        || (Settings.TopicPathId && id != Settings.TopicPathId)
        || config.GetPartitionConfig().HasMirrorFrom()
        || std::cmp_not_equal(config.GetPartitionConfig().GetLifetimeSeconds(), Definition.GetRetentionPeriodSeconds())
        || topic.GetTotalGroupCount() != Definition.GetTopicPartitions())
    {
        error = "CDC destination topic identity or configuration changed";
        return false;
    }
    THashSet<ui32> partitionIds;
    if (config.GetPartitionStrategy().GetPartitionStrategyType() != NKikimrPQ::TPQTabletConfig::DISABLED
        || topic.PartitionsSize() != topic.GetTotalGroupCount())
    {
        error = "CDC destination partition layout changed";
        return false;
    }
    for (const auto& partition : topic.GetPartitions()) {
        if (partition.GetStatus() != NKikimrPQ::Active
            || partition.GetPartitionId() >= topic.GetTotalGroupCount()
            || partition.ParentPartitionIdsSize() || partition.ChildPartitionIdsSize()
            || !partitionIds.insert(partition.GetPartitionId()).second)
        {
            error = "CDC destination partition layout changed";
            return false;
        }
    }
    Settings.TopicPathId = id;

    if (self.GetOwner() != owner || !self.GetACL().empty()) {
        error = "CDC destination requires inherited owner and ACL";
        return false;
    }
    if (InitialCreateTxId && self.GetCreateTxId() != InitialCreateTxId) {
        error = "CDC topic was not created by the saved creation request";
        return false;
    }
    NeedsTopicSetup = config.GetReplicationSourceConsumer().empty();
    if (NeedsTopicSetup) {
        if (self.GetVersion().GetPQVersion() != 1 || config.ConsumersSize()) {
            error = "CDC destination changed before initial topic setup";
            return false;
        }
        return true;
    }

    // The first ALTER attaches the topic. Later consumer changes can advance its version.
    if (config.GetReplicationSourceConsumer() != Settings.Consumer
        || self.GetVersion().GetPQVersion() < 2)
    {
        error = "CDC destination registration changed or was not applied";
        return false;
    }

    if (config.GetPartitionConfig().GetStorageLimitBytes() != Topic.GetPartitionConfig().GetStorageLimitBytes()) {
        error = "CDC destination topic storage limit changed";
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
    CopyTopicSetup(Topic, config);

    auto& topic = *tx.AddApplyIf();
    topic.SetPathId(Settings.TopicPathId.LocalPathId);
    topic.SetPathVersion(record.GetPathDescription().GetSelf().GetPathVersion());
    auto& table = *tx.AddApplyIf();
    table.SetPathId(Settings.TablePathId.LocalPathId);
    table.SetPathVersion(TableVersion);
}

void TCdcCreation::FillCreate(NKikimrSchemeOp::TModifyScheme& tx) const {
    tx.Clear();
    tx.SetWorkingDir(TString(ExtractParent(TablePath)));
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateCdcStream);
    auto& stream = *tx.MutableCreateCdcStream();
    stream = Definition;
    // Inherit the table's split boundaries, including for non-numeric keys.
    stream.ClearTopicPartitions();
    auto& condition = *tx.AddApplyIf();
    condition.SetPathId(Settings.TablePathId.LocalPathId);
    condition.SetPathVersion(TableVersion);
}

}
