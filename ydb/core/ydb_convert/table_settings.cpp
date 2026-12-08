#include "column_families.h"
#include "table_description.h"
#include "table_settings.h"

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/follower_group.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>

#include <ydb/library/conclusion/status.h>

#include <util/generic/hash.h>
#include <util/generic/list.h>
#include <util/string/builder.h>

namespace NKikimr {

void MEWarning(const TString& settingName, TList<TString>& warnings) {
    warnings.push_back(TStringBuilder() << "Table profile and " << settingName << " are set. They are mutually exclusive. "
        << "Use either one of them.");
}

namespace {
    const ui32 defaultMinPartitions = 1;
    const ui64 defaultSizeToSplit = 2ul << 30; // 2048 Mb

    template <typename TYdbProto>
    ui32 CalculateDefaultMinPartitions(const TYdbProto& proto) {
        switch (proto.partitions_case()) {
        case TYdbProto::kUniformPartitions:
            return static_cast<ui32>(proto.uniform_partitions());
        case TYdbProto::kPartitionAtKeys:
            return proto.partition_at_keys().split_points().size() + 1;
        default:
            return defaultMinPartitions;
        }
    }

    bool ConvertDetailedMetricsLevel(Ydb::Table::MetricsSettings::MetricsLevel level,
        NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel& out,
        Ydb::StatusIds::StatusCode& code, TString& error)
    {
        switch (level) {
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_UNSPECIFIED:
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE:
            // This internal value disables detailed metrics only, preserving
            // ordinary database metrics and overriding the database default.
            out = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled;
            return true;
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE:
            out = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable;
            return true;
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION:
            out = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition;
            return true;
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_DISABLED:
            code = Ydb::StatusIds::BAD_REQUEST;
            error = "DISABLED metrics level is not supported; use DATABASE to disable detailed metrics";
            return false;
        default:
            code = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Unknown metrics level: " << static_cast<int>(level);
            return false;
        }
    }
}

template <class TYdbProto>
bool FillPartitioningPolicy(
    NKikimrSchemeOp::TPartitionConfig& partitionConfig,
    const TYdbProto& proto,
    Ydb::StatusIds::StatusCode& code, TString& error
) {
    const auto& partitioningSettings = proto.partitioning_settings();

    switch (partitioningSettings.partitioning_by_size()) {
    case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
    {
        if (partitioningSettings.partition_size_mb()) {
            auto &policy = *partitionConfig.MutablePartitioningPolicy();
            policy.SetSizeToSplit((1 << 20) * partitioningSettings.partition_size_mb());
            if (!partitioningSettings.min_partitions_count()) {
                policy.SetMinPartitionsCount(CalculateDefaultMinPartitions(proto));
            }
        }
        break;
    }
    case Ydb::FeatureFlag::ENABLED:
    {
        auto &policy = *partitionConfig.MutablePartitioningPolicy();
        if (partitioningSettings.partition_size_mb()) {
            policy.SetSizeToSplit((1 << 20) * partitioningSettings.partition_size_mb());
        } else {
            policy.SetSizeToSplit(defaultSizeToSplit);
        }
        if (!partitioningSettings.min_partitions_count()) {
            policy.SetMinPartitionsCount(CalculateDefaultMinPartitions(proto));
        }
        break;
    }
    case Ydb::FeatureFlag::DISABLED:
    {
        if (partitioningSettings.partition_size_mb()) {
            code = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Auto partitioning partition size is set while "
                "auto partitioning by size is disabled";
            return false;
        }
        auto &policy = *partitionConfig.MutablePartitioningPolicy();
        policy.SetSizeToSplit(0);
        break;
    }
    default:
        code = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Unknown auto partitioning by size feature flag status: '"
            << (ui32)partitioningSettings.partitioning_by_size() << "'";
        return false;
    }

    switch (partitioningSettings.partitioning_by_load()) {
    case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
    {
        break;
    }
    case Ydb::FeatureFlag::ENABLED:
    {
        auto &policy = *partitionConfig.MutablePartitioningPolicy();
        policy.MutableSplitByLoadSettings()->SetEnabled(true);
        if (!partitioningSettings.min_partitions_count()) {
            policy.SetMinPartitionsCount(CalculateDefaultMinPartitions(proto));
        }
        break;
    }
    case Ydb::FeatureFlag::DISABLED:
    {
        auto &policy = *partitionConfig.MutablePartitioningPolicy();
        policy.MutableSplitByLoadSettings()->SetEnabled(false);
        break;
    }
    default:
        code = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Unknown auto partitioning by load feature flag status: '"
            << (ui32)partitioningSettings.partitioning_by_load() << "'";
        return false;
    }

    if (partitioningSettings.min_partitions_count()) {
        auto &policy = *partitionConfig.MutablePartitioningPolicy();
        policy.SetMinPartitionsCount(partitioningSettings.min_partitions_count());
    }

    if (partitioningSettings.max_partitions_count()) {
        auto &policy = *partitionConfig.MutablePartitioningPolicy();
        policy.SetMaxPartitionsCount(partitioningSettings.max_partitions_count());
    }

    return true;
}

template <typename TYdbProto>
bool FillPartitions(
    NKikimrSchemeOp::TTableDescription& tableDesc,
    const TYdbProto& proto,
    Ydb::StatusIds::StatusCode& code, TString& error
) {
    switch (proto.partitions_case()) {
    case TYdbProto::kUniformPartitions:
        tableDesc.SetUniformPartitionsCount(proto.uniform_partitions());
        break;
    case TYdbProto::kPartitionAtKeys:
        if (!CopyExplicitPartitions(tableDesc, proto.partition_at_keys(), code, error)) {
            return false;
        }
        break;
    default:
        break;
    }

    return true;
}

bool FillCreateTableSettingsDesc(NKikimrSchemeOp::TTableDescription& tableDesc,
    const Ydb::Table::CreateTableRequest& proto,
    Ydb::StatusIds::StatusCode& code, TString& error, TList<TString>& warnings, bool tableProfileSet)
{
    auto &partitionConfig = *tableDesc.MutablePartitionConfig();

    if (proto.has_partitioning_settings()) {
        if (tableProfileSet) {
            MEWarning("PartitioningSettings", warnings);
        }
        if (!FillPartitioningPolicy(partitionConfig, proto, code, error)) {
            return false;
        }
    }

    if (proto.partitions_case() != Ydb::Table::CreateTableRequest::PARTITIONS_NOT_SET) {
        if (tableProfileSet) {
            MEWarning("Partitions", warnings);
        }
        if (!FillPartitions(tableDesc, proto, code, error)) {
            return false;
        }
    }

    if (proto.key_bloom_filter() != Ydb::FeatureFlag::STATUS_UNSPECIFIED && tableProfileSet) {
        MEWarning("KeyBloomFilter", warnings);
    }
    switch (proto.key_bloom_filter()) {
    case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
        break;
    case Ydb::FeatureFlag::ENABLED:
    {
        partitionConfig.SetEnableFilterByKey(true);
        break;
    }
    case Ydb::FeatureFlag::DISABLED:
        partitionConfig.SetEnableFilterByKey(false);
        break;
    default:
        code = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Unknown key bloom filter feature flag status: '"
            << (ui32)proto.key_bloom_filter() << "'";
        return false;
    }

    if (proto.has_read_replicas_settings()) {
        if (tableProfileSet) {
            MEWarning("ReadReplicasSettings", warnings);
            partitionConfig.ClearFollowerCount();
            partitionConfig.ClearCrossDataCenterFollowerCount();
            partitionConfig.ClearAllowFollowerPromotion();
            partitionConfig.ClearFollowerGroups();
        }
        auto& readReplicasSettings = proto.read_replicas_settings();
        switch (readReplicasSettings.settings_case()) {
        case Ydb::Table::ReadReplicasSettings::kPerAzReadReplicasCount:
        {
            auto& followerGroup = *partitionConfig.AddFollowerGroups();
            followerGroup.SetFollowerCount(readReplicasSettings.per_az_read_replicas_count());
            followerGroup.SetRequireAllDataCenters(true);
            followerGroup.SetFollowerCountPerDataCenter(true);
            break;
        }
        case Ydb::Table::ReadReplicasSettings::kAnyAzReadReplicasCount:
        {
            auto& followerGroup = *partitionConfig.AddFollowerGroups();
            followerGroup.SetFollowerCount(readReplicasSettings.any_az_read_replicas_count());
            followerGroup.SetRequireAllDataCenters(false);
            break;
        }
        default:
            code = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Unknown read_replicas_settings type";
            return false;
        }
    }

    if (proto.has_ttl_settings()) {
        if (!FillTtlSettings(tableDesc, proto.ttl_settings(), code, error)) {
            return false;
        }
    }

    if (proto.has_storage_settings()) {
        TColumnFamilyManager families(tableDesc.MutablePartitionConfig());
        if (!families.ApplyStorageSettings(proto.storage_settings(), &code, &error)) {
            return false;
        }
    }

    if (proto.has_metrics_settings()) {
        NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel level;
        if (!ConvertDetailedMetricsLevel(proto.metrics_settings().metrics_level(), level, code, error)) {
            return false;
        }
        tableDesc.MutableDetailedMetricsSettings()->MutableConfigured()->SetMetricsLevel(level);
    }

    tableDesc.SetTemporary(proto.Gettemporary());

    return true;
}

bool FillCreateTableSettingsDesc(NKikimrSchemeOp::TColumnTableDescription& tableDesc,
    const Ydb::Table::CreateTableRequest& proto,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    auto& hashSharding = *tableDesc.MutableSharding()->MutableHashSharding();
    
    // NOTICE: public Ydb::Table::CreateTableRequest doesn't have sharding setting
    hashSharding.SetFunction(NKikimrSchemeOp::TColumnTableSharding::THashSharding::HASH_FUNCTION_CONSISTENCY_64);

    if (proto.has_partitioning_settings()) {
        auto& partitioningSettings = proto.partitioning_settings();
        hashSharding.MutableColumns()->CopyFrom(partitioningSettings.partition_by());
        if (partitioningSettings.min_partitions_count()) {
            tableDesc.SetColumnShardCount(partitioningSettings.min_partitions_count());
        }
    }
    
    if (proto.partitions_case() != Ydb::Table::CreateTableRequest::PARTITIONS_NOT_SET) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "Partitions are not supported";
        return false;
    }

    if (proto.key_bloom_filter() != Ydb::FeatureFlag::STATUS_UNSPECIFIED) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "Key bloom filter settings are not supported";
        return false;
    }
    
    if (proto.has_read_replicas_settings()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "Read replicas settings are not supported";
        return false;
    }

    if (proto.has_ttl_settings()) {
        if (!FillTtlSettings(*tableDesc.MutableTtlSettings()->MutableEnabled(), proto.ttl_settings(), code, error)) {
            return false;
        }
    }
    
    if (proto.has_storage_settings()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "Storage settings are not supported";
        return false;
    }

    if (proto.has_metrics_settings()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "Metrics settings are not supported";
        return false;
    }

    tableDesc.SetTemporary(proto.temporary());

    return true;
}

template <typename TRequest>
static bool FillAlterTableSettingsDescImpl(NKikimrSchemeOp::TTableDescription& tableDesc,
    const TRequest& proto,
    Ydb::StatusIds::StatusCode& code, TString& error, bool changed)
{
    bool hadPartitionConfig = tableDesc.HasPartitionConfig();
    auto &partitionConfig = *tableDesc.MutablePartitionConfig();

    if (proto.has_alter_partitioning_settings()) {
        auto& alterSettings = proto.alter_partitioning_settings();

        switch (alterSettings.partitioning_by_size()) {
        case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
            if (alterSettings.partition_size_mb()) {
                auto &policy = *partitionConfig.MutablePartitioningPolicy();
                policy.SetSizeToSplit((1 << 20) * alterSettings.partition_size_mb());
                changed = true;
            }
            break;
        case Ydb::FeatureFlag::ENABLED:
        {
            auto &policy = *partitionConfig.MutablePartitioningPolicy();
            if (alterSettings.partition_size_mb()) {
                policy.SetSizeToSplit((1 << 20) * alterSettings.partition_size_mb());
            } else {
                policy.SetSizeToSplit(defaultSizeToSplit);
            }
            if (!alterSettings.min_partitions_count()) {
                policy.SetMinPartitionsCount(defaultMinPartitions);
            }
            changed = true;
            break;
        }
        case Ydb::FeatureFlag::DISABLED:
        {
            if (alterSettings.partition_size_mb()) {
                code = Ydb::StatusIds::BAD_REQUEST;
                error = TStringBuilder() << "Auto partitioning partition size is set while "
                    "auto partitioning by size is disabled";
                return false;
            }
            auto &policy = *partitionConfig.MutablePartitioningPolicy();
            policy.SetSizeToSplit(0);
            changed = true;
            break;
        }
        default:
            code = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Unknown auto partitioning by size feature flag status: '"
                << (ui32)alterSettings.partitioning_by_size() << "'";
            return false;
        }

        switch (alterSettings.partitioning_by_load()) {
        case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
        {
            changed = true;
            break;
        }
        case Ydb::FeatureFlag::ENABLED:
        {
            auto &policy = *partitionConfig.MutablePartitioningPolicy();
            policy.MutableSplitByLoadSettings()->SetEnabled(true);
            if (!alterSettings.min_partitions_count()) {
                policy.SetMinPartitionsCount(defaultMinPartitions);
            }
            changed = true;
            break;
        }
        case Ydb::FeatureFlag::DISABLED:
        {
            auto &policy = *partitionConfig.MutablePartitioningPolicy();
            policy.MutableSplitByLoadSettings()->SetEnabled(false);
            changed = true;
            break;
        }
        default:
            code = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Unknown auto partitioning by load feature flag status: '"
                << (ui32)alterSettings.partitioning_by_load() << "'";
            return false;
        }

        if (alterSettings.min_partitions_count()) {
            auto &policy = *partitionConfig.MutablePartitioningPolicy();
            policy.SetMinPartitionsCount(alterSettings.min_partitions_count());
            changed = true;
        }

        if (alterSettings.max_partitions_count()) {
            auto &policy = *partitionConfig.MutablePartitioningPolicy();
            policy.SetMaxPartitionsCount(alterSettings.max_partitions_count());
            changed = true;
        }
    }

    switch (proto.set_key_bloom_filter()) {
    case Ydb::FeatureFlag::STATUS_UNSPECIFIED:
        break;
    case Ydb::FeatureFlag::ENABLED:
        partitionConfig.SetEnableFilterByKey(true);
        changed = true;
        break;
    case Ydb::FeatureFlag::DISABLED:
        partitionConfig.SetEnableFilterByKey(false);
        changed = true;
        break;
    default:
        code = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Unknown key bloom filter feature flag status: '"
            << (ui32)proto.set_key_bloom_filter() << "'";
        return false;
    }

    if (proto.has_set_read_replicas_settings()) {
        auto& readReplicasSettings = proto.set_read_replicas_settings();
        switch (readReplicasSettings.settings_case()) {
        case Ydb::Table::ReadReplicasSettings::kPerAzReadReplicasCount:
        {
            auto& followerGroup = *partitionConfig.AddFollowerGroups();
            followerGroup.SetFollowerCount(readReplicasSettings.per_az_read_replicas_count());
            followerGroup.SetRequireAllDataCenters(true);
            followerGroup.SetFollowerCountPerDataCenter(true);
            break;
        }
        case Ydb::Table::ReadReplicasSettings::kAnyAzReadReplicasCount:
        {
            auto& followerGroup = *partitionConfig.AddFollowerGroups();
            followerGroup.SetFollowerCount(readReplicasSettings.any_az_read_replicas_count());
            followerGroup.SetRequireAllDataCenters(false);
            break;
        }
        default:
            code = Ydb::StatusIds::BAD_REQUEST;
            error = TStringBuilder() << "Unknown read_replicas_settings type";
            return false;
        }
        changed = true;
    }

    if (proto.has_set_ttl_settings()) {
        if (!FillTtlSettings(tableDesc, proto.set_ttl_settings(), code, error)) {
            return false;
        }
        changed = changed || partitionConfig.HasTieringPolicy();
    } else if (proto.has_drop_ttl_settings()) {
        tableDesc.MutableTTLSettings()->MutableDisabled();
    }

    if (proto.has_set_metrics_settings()) {
        NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel level;
        if (!ConvertDetailedMetricsLevel(proto.set_metrics_settings().metrics_level(), level, code, error)) {
            return false;
        }
        tableDesc.MutableDetailedMetricsSettings()->MutableConfigured()->SetMetricsLevel(level);
        changed = true;
    } else if (proto.has_drop_metrics_settings()) {
        tableDesc.MutableDetailedMetricsSettings()->MutableNotConfigured();
        changed = true;
    }

    if (!changed && !hadPartitionConfig) {
        tableDesc.ClearPartitionConfig();
    }

    return true;
}

bool FillAlterTableSettingsDesc(NKikimrSchemeOp::TTableDescription& tableDesc,
    const Ydb::Table::AlterTableRequest& proto,
    Ydb::StatusIds::StatusCode& code, TString& error, bool changed)
{
    return FillAlterTableSettingsDescImpl(tableDesc, proto, code, error, changed);
}

bool FillAlterTableSettingsDesc(NKikimrSchemeOp::TTableDescription& tableDesc,
    const NKikimrKqp::TKqpAlterTableRequest& proto,
    Ydb::StatusIds::StatusCode& code, TString& error, bool changed)
{
    return FillAlterTableSettingsDescImpl(tableDesc, proto, code, error, changed);
}

bool FillIndexTablePartitioning(
    std::vector<NKikimrSchemeOp::TTableDescription>& indexImplTableDescriptions,
    const Ydb::Table::TableIndex& index,
    Ydb::StatusIds::StatusCode& code, TString& error
) {
    auto fillIndexPartitioning = [&](const Ydb::Table::GlobalIndexSettings& settings, NKikimrSchemeOp::TTableDescription& indexImplTableDescription) {
        auto& partitionConfig = *indexImplTableDescription.MutablePartitionConfig();

        if (settings.has_partitioning_settings()) {
            if (!FillPartitioningPolicy(partitionConfig, settings, code, error)) {
                return false;
            }
        }
        if (settings.partitions_case() != Ydb::Table::GlobalIndexSettings::PARTITIONS_NOT_SET) {
            if (!FillPartitions(indexImplTableDescription, settings, code, error)) {
                return false;
            }
        }
        if (settings.has_read_replicas_settings()) {
            const auto& readReplicasSettings = settings.read_replicas_settings();
            switch (readReplicasSettings.settings_case()) {
            case Ydb::Table::ReadReplicasSettings::kPerAzReadReplicasCount:
            {
                auto& followerGroup = *partitionConfig.AddFollowerGroups();
                followerGroup.SetFollowerCount(readReplicasSettings.per_az_read_replicas_count());
                followerGroup.SetRequireAllDataCenters(true);
                followerGroup.SetFollowerCountPerDataCenter(true);
                break;
            }
            case Ydb::Table::ReadReplicasSettings::kAnyAzReadReplicasCount:
            {
                auto& followerGroup = *partitionConfig.AddFollowerGroups();
                followerGroup.SetFollowerCount(readReplicasSettings.any_az_read_replicas_count());
                followerGroup.SetRequireAllDataCenters(false);
                break;
            }
            default:
                code = Ydb::StatusIds::BAD_REQUEST;
                error = TStringBuilder() << "Unknown read_replicas_settings type";
                return false;
            }
        }
        return true;
    };

    switch (index.type_case()) {
    case Ydb::Table::TableIndex::kGlobalIndex:
        indexImplTableDescriptions.resize(1);
        if (!fillIndexPartitioning(index.global_index().settings(), indexImplTableDescriptions[0])) {
            return false;
        }
        break;

    case Ydb::Table::TableIndex::kGlobalAsyncIndex:
        indexImplTableDescriptions.resize(1);
        if (!fillIndexPartitioning(index.global_async_index().settings(), indexImplTableDescriptions[0])) {
            return false;
        }
        break;

    case Ydb::Table::TableIndex::kGlobalUniqueIndex:
        indexImplTableDescriptions.resize(1);
        if (!fillIndexPartitioning(index.global_unique_index().settings(), indexImplTableDescriptions[0])) {
            return false;
        }
        break;

    case Ydb::Table::TableIndex::kGlobalVectorKmeansTreeIndex:
    case Ydb::Table::TableIndex::kGlobalHnswIndex: {
        const auto& vectorIndex = index.type_case() == Ydb::Table::TableIndex::kGlobalHnswIndex
            ? index.global_hnsw_index()
            : index.global_vector_kmeans_tree_index();
        const bool prefixVectorIndex = index.index_columns().size() > 1;
        indexImplTableDescriptions.resize(prefixVectorIndex ? 3 : 2);
        if (!fillIndexPartitioning(vectorIndex.level_table_settings(), indexImplTableDescriptions[NTableIndex::NKMeans::LevelTablePosition])) {
            return false;
        }
        if (!fillIndexPartitioning(vectorIndex.posting_table_settings(), indexImplTableDescriptions[NTableIndex::NKMeans::PostingTablePosition])) {
            return false;
        }
        if (prefixVectorIndex) {
            if (!fillIndexPartitioning(vectorIndex.prefix_table_settings(), indexImplTableDescriptions[NTableIndex::NKMeans::PrefixTablePosition])) {
                return false;
            }
        }
        break;
    }
    case Ydb::Table::TableIndex::kGlobalFulltextPlainIndex:
        indexImplTableDescriptions.resize(1);
        if (!fillIndexPartitioning(index.global_fulltext_plain_index().settings(), indexImplTableDescriptions[0])) {
            return false;
        }
        break;

    case Ydb::Table::TableIndex::kGlobalFulltextRelevanceIndex:
        indexImplTableDescriptions.resize(4);
        if (!fillIndexPartitioning(index.global_fulltext_relevance_index().dict_table_settings(), indexImplTableDescriptions[NTableIndex::NFulltext::DictTablePosition])) {
            return false;
        }
        if (!fillIndexPartitioning(index.global_fulltext_relevance_index().docs_table_settings(), indexImplTableDescriptions[NTableIndex::NFulltext::DocsTablePosition])) {
            return false;
        }
        if (!fillIndexPartitioning(index.global_fulltext_relevance_index().stats_table_settings(), indexImplTableDescriptions[NTableIndex::NFulltext::StatsTablePosition])) {
            return false;
        }
        if (!fillIndexPartitioning(index.global_fulltext_relevance_index().posting_table_settings(), indexImplTableDescriptions[NTableIndex::NFulltext::PostingTablePosition])) {
            return false;
        }
        break;

    case Ydb::Table::TableIndex::kGlobalJsonIndex:
        indexImplTableDescriptions.resize(1);
        if (!fillIndexPartitioning(index.global_json_index().settings(), indexImplTableDescriptions[0])) {
            return false;
        }
        break;

    case Ydb::Table::TableIndex::kLocalBloomFilterIndex:
    case Ydb::Table::TableIndex::kLocalBloomNgramFilterIndex:
    case Ydb::Table::TableIndex::kLocalMinMaxIndex:
        break;

    case Ydb::Table::TableIndex::TYPE_NOT_SET:
        break;
    }

    return true;
}

namespace {

template <typename MutableDateTypeColumn, typename MutableValueSinceUnixEpoch>
TConclusionStatus FillTtlExpressionImpl(MutableDateTypeColumn&& mutable_date_type_column,
    MutableValueSinceUnixEpoch&& mutable_value_since_unix_epoch, const TString& column, const NKikimrSchemeOp::TTTLSettings::EUnit unit,
    const ui32 expireAfterSeconds) {
    switch (unit) {
    case NKikimrSchemeOp::TTTLSettings::UNIT_AUTO: {
        auto* mode = mutable_date_type_column();
        mode->set_column_name(column);
        mode->set_expire_after_seconds(expireAfterSeconds);
    } break;

    case NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS:
    case NKikimrSchemeOp::TTTLSettings::UNIT_MILLISECONDS:
    case NKikimrSchemeOp::TTTLSettings::UNIT_MICROSECONDS:
    case NKikimrSchemeOp::TTTLSettings::UNIT_NANOSECONDS: {
        auto* mode = mutable_value_since_unix_epoch();
        mode->set_column_name(column);
        mode->set_column_unit(static_cast<Ydb::Table::ValueSinceUnixEpochModeSettings::Unit>(unit));
        mode->set_expire_after_seconds(expireAfterSeconds);
    } break;

    default:
        return TConclusionStatus::Fail("Undefined column unit");
    }
    return TConclusionStatus::Success();
};

TConclusionStatus FillLegacyTtlMode(
    Ydb::Table::TtlSettings& out, const TString& column, const NKikimrSchemeOp::TTTLSettings::EUnit unit, const ui32 expireAfterSeconds) {
    return FillTtlExpressionImpl(
        [&out]() mutable {
            return out.mutable_date_type_column();
        },
        [&out]() mutable {
            return out.mutable_value_since_unix_epoch();
        },
        column, unit, expireAfterSeconds);
}

TConclusionStatus FillPublicTtlAction(Ydb::Table::TtlTier& out, const NKikimrSchemeOp::TTTLSettings::TTier& in) {
    switch (in.GetActionCase()) {
        case NKikimrSchemeOp::TTTLSettings::TTier::kDelete:
            out.mutable_delete_();
            return TConclusionStatus::Success();
        case NKikimrSchemeOp::TTTLSettings::TTier::kEvictToExternalStorage:
            out.mutable_evict_to_external_storage()->set_storage(in.GetEvictToExternalStorage().GetStorage());
            if (in.GetEvictToExternalStorage().HasObjectKeyPrefix()) {
                out.mutable_evict_to_external_storage()->set_object_key_prefix(in.GetEvictToExternalStorage().GetObjectKeyPrefix());
            }
            return TConclusionStatus::Success();
        case NKikimrSchemeOp::TTTLSettings::TTier::kMoveToTier:
            if (in.GetMoveToTier().GetTierName().empty()) {
                return TConclusionStatus::Fail("Missing target tier name");
            }
            out.mutable_move_to_tier()->set_tier_name(in.GetMoveToTier().GetTierName());
            return TConclusionStatus::Success();
        case NKikimrSchemeOp::TTTLSettings::TTier::ACTION_NOT_SET:
            return TConclusionStatus::Fail("Undefined tier action");
    }
    return TConclusionStatus::Fail("Undefined tier action");
}

TConclusionStatus FillSchemeTtlAction(NKikimrSchemeOp::TTTLSettings::TTier& out, const Ydb::Table::TtlTier& in) {
    switch (in.action_case()) {
        case Ydb::Table::TtlTier::kDelete:
            out.MutableDelete();
            return TConclusionStatus::Success();
        case Ydb::Table::TtlTier::kEvictToExternalStorage:
            out.MutableEvictToExternalStorage()->SetStorage(in.evict_to_external_storage().storage());
            if (in.evict_to_external_storage().has_object_key_prefix()) {
                out.MutableEvictToExternalStorage()->SetObjectKeyPrefix(in.evict_to_external_storage().object_key_prefix());
            }
            return TConclusionStatus::Success();
        case Ydb::Table::TtlTier::kMoveToTier:
            if (in.move_to_tier().tier_name().empty()) {
                return TConclusionStatus::Fail("Missing target tier name");
            }
            out.MutableMoveToTier()->SetTierName(in.move_to_tier().tier_name());
            return TConclusionStatus::Success();
        case Ydb::Table::TtlTier::ACTION_NOT_SET:
            return TConclusionStatus::Fail("Tier action is undefined");
    }
    return TConclusionStatus::Fail("Tier action is undefined");
}

}   // namespace

template <typename TTtl>
bool FillPublicTtlSettingsImpl(Ydb::Table::TtlSettings& out, const TTtl& in, Ydb::StatusIds::StatusCode& code, TString& error) {
    auto bad_request = [&code, &error](const TString& message) -> bool {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = message;
        return false;
    };

    if (!in.TiersSize()) {
        // handle legacy input format for backwards-compatibility
        const auto status = FillLegacyTtlMode(out, in.GetColumnName(), in.GetColumnUnit(), in.GetExpireAfterSeconds());
        if (status.IsFail()) {
            return bad_request(status.GetErrorMessage());
        }
    } else if (in.TiersSize() == 1 && in.GetTiers(0).HasDelete()) {
        // convert delete-only TTL to legacy mode for backwards-compatibility
        const auto& tier = in.GetTiers(0);
        const auto status = FillLegacyTtlMode(out, in.GetColumnName(), in.GetColumnUnit(),
            tier.GetApplyAfterSeconds());
        if (status.IsFail()) {
            return bad_request(status.GetErrorMessage());
        }
    } else {
        for (const auto& inTier : in.GetTiers()) {
            auto& outTier = *out.mutable_tiered_ttl()->add_tiers();
            auto exprStatus = FillTtlExpressionImpl(
                [&outTier]() mutable {
                    return outTier.mutable_date_type_column();
                },
                [&outTier]() mutable {
                    return outTier.mutable_value_since_unix_epoch();
                },
                in.GetColumnName(), in.GetColumnUnit(), inTier.GetApplyAfterSeconds());
            if (exprStatus.IsFail()) {
                return bad_request(exprStatus.GetErrorMessage());
            }

            if constexpr (!std::is_same_v<TTtl, NKikimrSchemeOp::TTTLSettings::TEnabled>) {
                if (inTier.HasMoveToTier()) {
                    return bad_request("MoveToTier is supported only for row tables");
                }
            }
            const auto actionStatus = FillPublicTtlAction(outTier, inTier);
            if (actionStatus.IsFail()) {
                return bad_request(actionStatus.GetErrorMessage());
            }
        }
    }

    if constexpr (std::is_same_v<TTtl, NKikimrSchemeOp::TTTLSettings::TEnabled>) {
        if (in.HasSysSettings() && in.GetSysSettings().HasRunInterval()) {
            out.set_run_interval_seconds(TDuration::FromValue(in.GetSysSettings().GetRunInterval()).Seconds());
        }
    }

    return true;
}

template <typename TTtl>
bool FillSchemeTtlSettingsImpl(TTtl& out, const Ydb::Table::TtlSettings& in, Ydb::StatusIds::StatusCode& code, TString& error) {
    auto unsupported = [&code, &error](const TString& message) -> bool {
        code = Ydb::StatusIds::UNSUPPORTED;
        error = message;
        return false;
    };
    auto bad_request = [&code, &error](const TString& message) -> bool {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = message;
        return false;
    };

    auto setColumnUnit = [&unsupported](TTtl& out, const Ydb::Table::ValueSinceUnixEpochModeSettings::Unit unit) -> bool {
#define CASE_UNIT(type)                                         \
    case Ydb::Table::ValueSinceUnixEpochModeSettings::type:     \
        out.SetColumnUnit(NKikimrSchemeOp::TTTLSettings::type); \
        break

        switch (unit) {
            CASE_UNIT(UNIT_SECONDS);
            CASE_UNIT(UNIT_MILLISECONDS);
            CASE_UNIT(UNIT_MICROSECONDS);
            CASE_UNIT(UNIT_NANOSECONDS);
            default:
                return unsupported(TStringBuilder() << "Unsupported unit: " << static_cast<ui32>(unit));
        }
        return true;

#undef CASE_UNIT
    };

    switch (in.mode_case()) {
        case Ydb::Table::TtlSettings::kDateTypeColumn: {
            const auto& mode = in.date_type_column();
            auto* tier = out.AddTiers();
            tier->MutableDelete();
            tier->SetApplyAfterSeconds(mode.expire_after_seconds());
            out.SetColumnName(mode.column_name());
        } break;

        case Ydb::Table::TtlSettings::kValueSinceUnixEpoch: {
            const auto& mode = in.value_since_unix_epoch();
            auto* tier = out.AddTiers();
            tier->MutableDelete();
            tier->SetApplyAfterSeconds(mode.expire_after_seconds());
            out.SetColumnName(mode.column_name());
            if (!setColumnUnit(out, mode.column_unit())) {
                return false;
            }
        } break;

        case Ydb::Table::TtlSettings::kTieredTtl: {
            if (!in.tiered_ttl().tiers_size()) {
                return bad_request("No tiers in TTL settings");
            }

            std::optional<TString> columnName;
            std::optional<Ydb::Table::ValueSinceUnixEpochModeSettings::Unit> columnUnit;
            std::optional<Ydb::Table::TtlTier::ExpressionCase> expressionType;
            for (const auto& inTier : in.tiered_ttl().tiers()) {
                auto* outTier = out.AddTiers();
                TStringBuf tierColumnName;
                switch (inTier.expression_case()) {
                    case Ydb::Table::TtlTier::kDateTypeColumn: {
                        const auto& mode = inTier.date_type_column();
                        outTier->SetApplyAfterSeconds(mode.expire_after_seconds());
                        tierColumnName = mode.column_name();
                    } break;
                    case Ydb::Table::TtlTier::kValueSinceUnixEpoch: {
                        const auto& mode = inTier.value_since_unix_epoch();
                        outTier->SetApplyAfterSeconds(mode.expire_after_seconds());
                        tierColumnName = mode.column_name();
                        if (columnUnit) {
                            if (*columnUnit != mode.column_unit()) {
                                return bad_request(TStringBuilder()
                                                   << "Unit of the TTL columns must be the same for all tiers: "
                                                   << Ydb::Table::ValueSinceUnixEpochModeSettings::Unit_Name(*columnUnit)
                                                   << " != " << Ydb::Table::ValueSinceUnixEpochModeSettings::Unit_Name(mode.column_unit()));
                            }
                        } else {
                            columnUnit = mode.column_unit();
                        }
                    } break;
                    case Ydb::Table::TtlTier::kAbsoluteTimeRanges:
                        return unsupported("Absolute tier ranges require row table settings");
                    case Ydb::Table::TtlTier::EXPRESSION_NOT_SET:
                        return bad_request("Tier expression is undefined");
                }

                if (columnName) {
                    if (*columnName != tierColumnName) {
                        return bad_request(TStringBuilder() << "TTL columns must be the same for all tiers: " << *columnName << " != " << tierColumnName);
                    }
                } else {
                    columnName = tierColumnName;
                }

                if (expressionType) {
                    if (*expressionType != inTier.expression_case()) {
                        return bad_request("Expression type must be the same for all tiers");
                    }
                } else {
                    expressionType = inTier.expression_case();
                }

                if constexpr (!std::is_same_v<TTtl, NKikimrSchemeOp::TTTLSettings::TEnabled>) {
                    if (inTier.has_move_to_tier()) {
                        return unsupported("MoveToTier is supported only for row tables");
                    }
                }
                const auto actionStatus = FillSchemeTtlAction(*outTier, inTier);
                if (actionStatus.IsFail()) {
                    return bad_request(actionStatus.GetErrorMessage());
                }
            }

            out.SetColumnName(*columnName);
            if (columnUnit) {
                setColumnUnit(out, *columnUnit);
            }
        } break;

        case Ydb::Table::TtlSettings::MODE_NOT_SET:
            return bad_request("TTL mode is undefined");
    }

    std::optional<ui32> expireAfterSeconds;
    for (const auto& tier : out.GetTiers()) {
        if (tier.HasDelete()) {
            expireAfterSeconds = tier.GetApplyAfterSeconds();
        }
    }
    out.SetExpireAfterSeconds(expireAfterSeconds.value_or(std::numeric_limits<uint32_t>::max()));

    return true;
}

bool FillTtlSettings(NKikimrSchemeOp::TTableDescription& out, const Ydb::Table::TtlSettings& in,
        Ydb::StatusIds::StatusCode& code, TString& error) {
    bool hasAbsoluteRanges = false;
    for (const auto& tier : in.tiered_ttl().tiers()) {
        hasAbsoluteRanges = hasAbsoluteRanges || tier.has_absolute_time_ranges();
    }
    if (!hasAbsoluteRanges) {
        NKikimrSchemeOp::TTTLSettings::TEnabled settings;
        if (!FillTtlSettings(settings, in, code, error)) {
            return false;
        }
        out.MutableTTLSettings()->MutableEnabled()->Swap(&settings);
        return true;
    }

    const auto badRequest = [&code, &error](const TString& message) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = message;
        return false;
    };
    if (out.GetPartitionConfig().HasTieringPolicy()) {
        return badRequest("TTL settings and partition config both specify a tiering policy");
    }

    NKikimrSchemeOp::TTieringPolicySettings policy;
    THashMap<TString, int> ruleIndexByTier;
    Ydb::Table::TtlSettings relativeTtl;
    relativeTtl.set_run_interval_seconds(in.run_interval_seconds());
    std::optional<TString> columnName;
    std::optional<Ydb::Table::ValueSinceUnixEpochModeSettings::Unit> columnUnit;
    const auto bindColumn = [&](const TString& name, Ydb::Table::ValueSinceUnixEpochModeSettings::Unit unit) {
        if (name.empty()) {
            return badRequest("Missing tiering column name");
        }
        if (unit < Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_UNSPECIFIED
                || unit > Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_NANOSECONDS) {
            return badRequest(TStringBuilder() << "Unsupported unit: " << static_cast<ui32>(unit));
        }
        if (columnName && *columnName != name) {
            return badRequest(TStringBuilder() << "TTL columns must be the same for all tiers: " << *columnName << " != " << name);
        }
        if (columnUnit && *columnUnit != unit) {
            return badRequest("TTL column units must be the same for all tiers");
        }
        columnName = name;
        columnUnit = unit;
        return true;
    };

    const auto& tiers = in.tiered_ttl().tiers();
    for (int i = 0; i < tiers.size(); ++i) {
        const auto& tier = tiers[i];
        if (!tier.has_absolute_time_ranges()) {
            if (tier.action_case() != Ydb::Table::TtlTier::kDelete) {
                return badRequest("Absolute and relative cooling rules cannot be mixed in one policy");
            }
            if (i + 1 != tiers.size()) {
                return badRequest("Only the last tier in TTL settings can have Delete action");
            }
            switch (tier.expression_case()) {
                case Ydb::Table::TtlTier::kDateTypeColumn:
                    if (!bindColumn(tier.date_type_column().column_name(), Ydb::Table::ValueSinceUnixEpochModeSettings::UNIT_UNSPECIFIED)) {
                        return false;
                    }
                    break;
                case Ydb::Table::TtlTier::kValueSinceUnixEpoch:
                    if (!bindColumn(tier.value_since_unix_epoch().column_name(), tier.value_since_unix_epoch().column_unit())) {
                        return false;
                    }
                    break;
                case Ydb::Table::TtlTier::kAbsoluteTimeRanges:
                case Ydb::Table::TtlTier::EXPRESSION_NOT_SET:
                    return badRequest("Tier expression is undefined");
            }
            relativeTtl.mutable_tiered_ttl()->add_tiers()->CopyFrom(tier);
            continue;
        }

        if (!tier.has_move_to_tier()) {
            return badRequest("Absolute time ranges can only move rows to a named tier");
        }
        const auto& tierName = tier.move_to_tier().tier_name();
        if (tierName.empty()) {
            return badRequest("Missing target tier name");
        }
        const auto& expression = tier.absolute_time_ranges();
        if (!bindColumn(expression.column_name(), expression.column_unit())) {
            return false;
        }
        if (expression.ranges().empty()) {
            return badRequest("Absolute tiering rule has no ranges");
        }
        const auto [it, inserted] = ruleIndexByTier.try_emplace(tierName, policy.RulesSize());
        if (inserted) {
            policy.AddRules()->SetTierName(tierName);
        }
        auto* rule = policy.MutableRules(it->second);
        for (const auto& range : expression.ranges()) {
            if (!range.has_from_micros() && !range.has_to_micros()) {
                return badRequest("An absolute range must have at least one boundary");
            }
            if (range.has_from_micros() && range.has_to_micros()
                    && (range.from_micros() > range.to_micros()
                        || (range.from_micros() == range.to_micros() && !range.to_inclusive()))) {
                return badRequest("Invalid absolute range boundaries");
            }
            auto* target = rule->AddRanges();
            if (range.has_from_micros()) {
                target->MutableFrom()->SetAbsoluteMicros(range.from_micros());
            }
            if (range.has_to_micros()) {
                target->MutableTo()->SetAbsoluteMicros(range.to_micros());
            }
            target->SetToInclusive(range.to_inclusive());
        }
    }

    policy.SetColumnName(*columnName);
    policy.SetUnit(static_cast<NKikimrSchemeOp::TTTLSettings::EUnit>(*columnUnit));
    policy.SetFromTTL(true);
    NKikimrSchemeOp::TTTLSettings settings;
    if (relativeTtl.has_tiered_ttl()) {
        if (!FillTtlSettings(*settings.MutableEnabled(), relativeTtl, code, error)) {
            return false;
        }
    } else {
        settings.MutableDisabled();
    }
    out.MutablePartitionConfig()->MutableTieringPolicy()->Swap(&policy);
    out.MutableTTLSettings()->Swap(&settings);
    return true;
}

bool FillTtlSettings(Ydb::Table::TtlSettings& out, const NKikimrSchemeOp::TTTLSettings::TEnabled& in, Ydb::StatusIds::StatusCode& code, TString& error) {
    return FillPublicTtlSettingsImpl(out, in, code, error);
}

bool FillTtlSettings(Ydb::Table::TtlSettings& out, const NKikimrSchemeOp::TColumnDataLifeCycle::TTtl& in, Ydb::StatusIds::StatusCode& code, TString& error) {
    return FillPublicTtlSettingsImpl(out, in, code, error);
}

bool FillTtlSettings(NKikimrSchemeOp::TTTLSettings::TEnabled& out, const Ydb::Table::TtlSettings& in, Ydb::StatusIds::StatusCode& code, TString& error) {
    if (!FillSchemeTtlSettingsImpl(out, in, code, error)) {
        return false;
    }

    if (in.run_interval_seconds()) {
        out.MutableSysSettings()->SetRunInterval(TDuration::Seconds(in.run_interval_seconds()).GetValue());
    }

    return true;
}

bool FillTtlSettings(NKikimrSchemeOp::TColumnDataLifeCycle::TTtl& out, const Ydb::Table::TtlSettings& in, Ydb::StatusIds::StatusCode& code, TString& error) {
    return FillSchemeTtlSettingsImpl(out, in, code, error);
}

} // namespace NKikimr
