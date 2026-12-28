#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/scheme_helpers/helpers.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/table_helpers/helpers.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry_async.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry_settings.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry_sync.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/bulk_upsert_retry_state.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <ydb/public/sdk/cpp/src/client/impl/stats/stats.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>
#include <ydb/public/sdk/cpp/src/client/table/impl/client_session.h>
#include <ydb/public/sdk/cpp/src/client/table/impl/data_query.h>
#include <ydb/public/sdk/cpp/src/client/table/impl/request_migrator.h>
#include <ydb/public/sdk/cpp/src/client/table/impl/table_client.h>
#include <ydb/public/sdk/cpp/src/client/table/impl/transaction.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>

#include <google/protobuf/util/time_util.h>

#include <library/cpp/cache/cache.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/string_utils/misc/misc.h>

#include <util/generic/overloaded.h>
#include <util/random/random.h>
#include <util/string/join.h>
#include <util/stream/output.h>

#include <map>
#include <utility>

namespace NYdb::inline Dev {
namespace NTable {

using namespace NThreading;
using namespace NSessionPool;

////////////////////////////////////////////////////////////////////////////////

class TStorageSettings::TImpl {
public:
    TImpl() { }

    explicit TImpl(const Ydb::Table::StorageSettings& proto)
        : Proto_(proto)
    { }

public:
    const Ydb::Table::StorageSettings Proto_;
};

TStorageSettings::TStorageSettings()
    : Impl_(std::make_shared<TImpl>())
{ }

TStorageSettings::TStorageSettings(const Ydb::Table::StorageSettings& proto)
    : Impl_(std::make_shared<TImpl>(proto))
{ }

const Ydb::Table::StorageSettings& TStorageSettings::GetProto() const {
    return Impl_->Proto_;
}

std::optional<std::string> TStorageSettings::GetTabletCommitLog0() const {
    if (GetProto().has_tablet_commit_log0()) {
        return GetProto().tablet_commit_log0().media();
    } else {
        return { };
    }
}

std::optional<std::string> TStorageSettings::GetTabletCommitLog1() const {
    if (GetProto().has_tablet_commit_log1()) {
        return GetProto().tablet_commit_log1().media();
    } else {
        return { };
    }
}

std::optional<std::string> TStorageSettings::GetExternal() const {
    if (GetProto().has_external()) {
        return GetProto().external().media();
    } else {
        return { };
    }
}

std::optional<bool> TStorageSettings::GetStoreExternalBlobs() const {
    switch (GetProto().store_external_blobs()) {
        case Ydb::FeatureFlag::ENABLED:
            return true;
        case Ydb::FeatureFlag::DISABLED:
            return false;
        default:
            return { };
    }
}

std::optional<std::uint32_t> TStorageSettings::GetExternalDataChannelsCount() const {
    if (GetProto().has_external_data_channels_count()) {
        return GetProto().external_data_channels_count();
    } else {
        return { };
    }
}

////////////////////////////////////////////////////////////////////////////////

class TColumnFamilyDescription::TImpl {
public:
    explicit TImpl(const Ydb::Table::ColumnFamily& desc)
        : Proto_(desc)
    { }

public:
    const Ydb::Table::ColumnFamily Proto_;
};

TColumnFamilyDescription::TColumnFamilyDescription(const Ydb::Table::ColumnFamily& desc)
    : Impl_(std::make_shared<TImpl>(desc))
{ }

const Ydb::Table::ColumnFamily& TColumnFamilyDescription::GetProto() const {
    return Impl_->Proto_;
}

const std::string& TColumnFamilyDescription::GetName() const {
    return GetProto().name();
}

std::optional<std::string> TColumnFamilyDescription::GetData() const {
    if (GetProto().has_data()) {
        return GetProto().data().media();
    } else {
        return { };
    }
}

std::optional<EColumnFamilyCompression> TColumnFamilyDescription::GetCompression() const {
    switch (GetProto().compression()) {
        case Ydb::Table::ColumnFamily::COMPRESSION_NONE:
            return EColumnFamilyCompression::None;
        case Ydb::Table::ColumnFamily::COMPRESSION_LZ4:
            return EColumnFamilyCompression::LZ4;
        case Ydb::Table::ColumnFamily::COMPRESSION_ZSTD:
            return EColumnFamilyCompression::ZSTD;
        default:
            return { };
    }
}

std::optional<std::int32_t> TColumnFamilyDescription::GetCompressionLevel() const {
    if (GetProto().has_compression_level()) {
        return GetProto().compression_level();
    }
    return { };
}

std::optional<EColumnFamilyCacheMode> TColumnFamilyDescription::GetCacheMode() const {
    switch (GetProto().cache_mode()) {
        case Ydb::Table::ColumnFamily::CACHE_MODE_REGULAR:
            return EColumnFamilyCacheMode::Regular;
        case Ydb::Table::ColumnFamily::CACHE_MODE_IN_MEMORY:
            return EColumnFamilyCacheMode::InMemory;
        default:
            return { };
    }
}

std::optional<bool> TColumnFamilyDescription::GetKeepInMemory() const {
    switch (GetProto().keep_in_memory()) {
        case Ydb::FeatureFlag::ENABLED:
            return true;
        case Ydb::FeatureFlag::DISABLED:
            return false;
        default:
            return { };
    }
}

TBuildIndexOperation::TBuildIndexOperation(TStatus &&status, Ydb::Operations::Operation &&operation)
    : TOperation(std::move(status), std::move(operation))
{
    Ydb::Table::IndexBuildMetadata metadata;
    GetProto().metadata().UnpackTo(&metadata);
    Metadata_.State = static_cast<EBuildIndexState>(metadata.state());
    Metadata_.Progress = metadata.progress();
    const auto& desc = metadata.description();
    Metadata_.Path = desc.path();
    Metadata_.Desctiption = TProtoAccessor::FromProto(desc.index());
}

const TBuildIndexOperation::TMetadata& TBuildIndexOperation::Metadata() const {
    return Metadata_;
}

TCompact::TCompact(bool cascade, uint32_t maxShardsInFlight)
    : Cascade_(cascade)
    , MaxShardsInFlight_(maxShardsInFlight)
{}

TCompact::TCompact()
    : TCompact(false, 1)
{}

void TCompact::SerializeTo(Ydb::Table::CompactItem& proto) const {
    proto.set_cascade(Cascade_);
    proto.set_max_shards_in_flight(MaxShardsInFlight_);
}

TCompactionOperation::TCompactionOperation(TStatus &&status, Ydb::Operations::Operation &&operation)
    : TOperation(std::move(status), std::move(operation))
{
    Ydb::Table::CompactMetadata metadata;
    GetProto().metadata().UnpackTo(&metadata);
    Metadata_.State = static_cast<ECompactState>(metadata.state());
    Metadata_.Progress = metadata.progress();
    Metadata_.Path = metadata.path();
    Metadata_.Cascade = metadata.cascade();
    Metadata_.MaxInFlight = metadata.max_shards_in_flight();
    Metadata_.Total = metadata.shards_total();
    Metadata_.Done = metadata.shards_done();
}

const TCompactionOperation::TMetadata& TCompactionOperation::Metadata() const {
    return Metadata_;
}

TAnalyzeOperation::TAnalyzeOperation(TStatus &&status, Ydb::Operations::Operation &&operation)
    : TOperation(std::move(status), std::move(operation))
{
    Ydb::Table::AnalyzeMetadata metadata;
    GetProto().metadata().UnpackTo(&metadata);
    Metadata_.State = static_cast<EAnalyzeState>(metadata.state());
    Metadata_.Progress = metadata.progress();
    Metadata_.Paths.assign(metadata.paths().begin(), metadata.paths().end());
    Metadata_.InProgressPaths.assign(metadata.in_progress_paths().begin(),
                                     metadata.in_progress_paths().end());
    Metadata_.DonePaths.assign(metadata.done_paths().begin(),
                               metadata.done_paths().end());
}

const TAnalyzeOperation::TMetadata& TAnalyzeOperation::Metadata() const {
    return Metadata_;
}

TSetNotNullOperation::TSetNotNullOperation(TStatus &&status, Ydb::Operations::Operation &&operation)
    : TOperation(std::move(status), std::move(operation))
{
    Ydb::Table::SetNotNullMetadata metadata;
    GetProto().metadata().UnpackTo(&metadata);
    Metadata_.State = static_cast<ESetNotNullState>(metadata.state());
    Metadata_.Progress = metadata.progress();
    Metadata_.Path = metadata.path();
    Metadata_.Columns.assign(metadata.columns().begin(), metadata.columns().end());
}

const TSetNotNullOperation::TMetadata& TSetNotNullOperation::Metadata() const {
    return Metadata_;
}

////////////////////////////////////////////////////////////////////////////////

class TPartitioningSettings::TImpl {
public:
    TImpl() { }

    explicit TImpl(const Ydb::Table::PartitioningSettings& proto)
        : Proto_(proto)
    { }

public:
    const Ydb::Table::PartitioningSettings Proto_;
};

TPartitioningSettings::TPartitioningSettings()
    : Impl_(std::make_shared<TImpl>())
{ }

TPartitioningSettings::TPartitioningSettings(const Ydb::Table::PartitioningSettings& proto)
    : Impl_(std::make_shared<TImpl>(proto))
{ }

const Ydb::Table::PartitioningSettings& TPartitioningSettings::GetProto() const {
    return Impl_->Proto_;
}

std::optional<bool> TPartitioningSettings::GetPartitioningBySize() const {
    switch (GetProto().partitioning_by_size()) {
    case Ydb::FeatureFlag::ENABLED:
        return true;
    case Ydb::FeatureFlag::DISABLED:
        return false;
    default:
        return { };
    }
}

std::optional<bool> TPartitioningSettings::GetPartitioningByLoad() const {
    switch (GetProto().partitioning_by_load()) {
    case Ydb::FeatureFlag::ENABLED:
        return true;
    case Ydb::FeatureFlag::DISABLED:
        return false;
    default:
        return { };
    }
}

uint64_t TPartitioningSettings::GetPartitionSizeMb() const {
    return GetProto().partition_size_mb();
}

uint64_t TPartitioningSettings::GetMinPartitionsCount() const {
    return GetProto().min_partitions_count();
}

uint64_t TPartitioningSettings::GetMaxPartitionsCount() const {
    return GetProto().max_partitions_count();
}

////////////////////////////////////////////////////////////////////////////////

struct TTableStats {
    uint64_t Rows = 0;
    uint64_t Size = 0;
    uint64_t Partitions = 0;
    TInstant ModificationTime;
    TInstant CreationTime;
};

static TInstant ProtobufTimestampToTInstant(const google::protobuf::Timestamp& timestamp) {
    uint64_t lastModificationUs = timestamp.seconds() * 1000000;
    lastModificationUs += timestamp.nanos() / 1000;
    return TInstant::MicroSeconds(lastModificationUs);
}

static void SerializeTo(const TRenameIndex& rename, Ydb::Table::RenameIndexItem& proto) {
    proto.set_source_name(TStringType{rename.SourceName_});
    proto.set_destination_name(TStringType{rename.DestinationName_});
    proto.set_replace_destination(rename.ReplaceDestination_);
}

TExplicitPartitions TExplicitPartitions::FromProto(const Ydb::Table::ExplicitPartitions& proto) {
    TExplicitPartitions out;
    for (const auto& splitPoint : proto.split_points()) {
        TValue value(TType(splitPoint.type()), splitPoint.value());
        out.AppendSplitPoints(value);
    }
    return out;
}

void TExplicitPartitions::SerializeTo(Ydb::Table::ExplicitPartitions& proto) const {
    for (const auto& splitPoint : SplitPoints_) {
        auto* boundary = proto.add_split_points();
        boundary->mutable_type()->CopyFrom(TProtoAccessor::GetProto(splitPoint.GetType()));
        boundary->mutable_value()->CopyFrom(TProtoAccessor::GetProto(splitPoint));
    }
}

class TTableDescription::TImpl {
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

    template <typename TProto>
    TImpl(const TProto& proto)
        : StorageSettings_(proto.storage_settings())
        , PartitioningSettings_(proto.partitioning_settings())
        , HasStorageSettings_(proto.has_storage_settings())
        , HasPartitioningSettings_(proto.has_partitioning_settings())
    {
        // primary key
        for (const auto& pk : proto.primary_key()) {
            PrimaryKey_.push_back(pk);
        }

        // columns
        for (const auto& col : proto.columns()) {
            std::optional<bool> not_null;
            if (col.has_not_null()) {
                not_null = col.not_null();
            }
            std::optional<TSequenceDescription> sequenceDescription;
            switch (col.default_value_case()) {
                case Ydb::Table::ColumnMeta::kFromLiteral:
                    LiteralDefaults_.emplace(col.name(), col.from_literal());
                    break;
                case Ydb::Table::ColumnMeta::kFromSequence: {
                    const auto& fromSequence = col.from_sequence();
                    TSequenceDescription currentSequenceDescription;
                    currentSequenceDescription.Name = fromSequence.name();
                    if (fromSequence.has_set_val()) {
                        TSequenceDescription::TSetVal setVal;
                        setVal.NextUsed = fromSequence.set_val().next_used();
                        setVal.NextValue = fromSequence.set_val().next_value();
                        currentSequenceDescription.SetVal = std::move(setVal);
                    }
                    if (fromSequence.has_min_value()) {
                        currentSequenceDescription.MinValue = fromSequence.min_value();
                    }
                    if (fromSequence.has_max_value()) {
                        currentSequenceDescription.MaxValue = fromSequence.max_value();
                    }
                    if (fromSequence.has_start_value()) {
                        currentSequenceDescription.StartValue = fromSequence.start_value();
                    }
                    if (fromSequence.has_cache()) {
                        currentSequenceDescription.Cache = fromSequence.cache();
                    }
                    if (fromSequence.has_increment()) {
                        currentSequenceDescription.Increment = fromSequence.increment();
                    }
                    if (fromSequence.has_cycle()) {
                        currentSequenceDescription.Cycle = fromSequence.cycle();
                    }
                    if (fromSequence.has_data_type()) {
                        currentSequenceDescription.DataType = TType(fromSequence.data_type());
                    }
                    sequenceDescription = std::move(currentSequenceDescription);
                    break;
                }
                default: break;
            }
            Columns_.emplace_back(col.name(), col.type(), col.family(), not_null, std::move(sequenceDescription));
        }

        // indexes
        Indexes_.reserve(proto.indexes_size());
        for (const auto& index : proto.indexes()) {
            Indexes_.emplace_back(TProtoAccessor::FromProto(index));
        }

        // statistics
        MultiColumnStatistics_.reserve(proto.statistics_size());
        for (const auto& statistics : proto.statistics()) {
            MultiColumnStatistics_.emplace_back(TProtoAccessor::FromProto(statistics));
        }

        if constexpr (std::is_same_v<TProto, Ydb::Table::DescribeTableResult>) {
            // changefeeds
            Changefeeds_.reserve(proto.changefeeds_size());
            for (const auto& changefeed : proto.changefeeds()) {
                Changefeeds_.emplace_back(TProtoAccessor::FromProto(changefeed));
            }
        }

        // ttl settings
        if (auto ttlSettings = TTtlSettings::FromProto(proto.ttl_settings())) {
            TtlSettings_ = std::move(*ttlSettings);
        }

        if (proto.store_type()) {
            StoreType_ = (proto.store_type() == Ydb::Table::STORE_TYPE_COLUMN) ? EStoreType::Column : EStoreType::Row;
        }

        // column families
        ColumnFamilies_.reserve(proto.column_families_size());
        for (const auto& family : proto.column_families()) {
            ColumnFamilies_.emplace_back(family);
        }

        // attributes
        for (auto [key, value] : proto.attributes()) {
            Attributes_[key] = value;
        }

        // key bloom filter
        switch (proto.key_bloom_filter()) {
        case Ydb::FeatureFlag::ENABLED:
            KeyBloomFilter_ = true;
            break;
        case Ydb::FeatureFlag::DISABLED:
            KeyBloomFilter_ = false;
            break;
        default:
            break;
        }

        // read replicas settings
        ReadReplicasSettings_ = TReadReplicasSettings::FromProto(proto.read_replicas_settings());

        if (proto.has_metrics_settings()) {
            MetricsSettings_ = TMetricsSettings::FromProto(proto.metrics_settings());
        }
    }

public:
    TImpl(Ydb::Table::DescribeTableResult&& desc, const TDescribeTableSettings& describeSettings)
        : TImpl(desc)
    {
        Proto_ = std::move(desc);

        Owner_ = Proto_.self().owner();
        InterruptInheritance_ = Proto_.self().interrupt_permission_inheritance();
        PermissionToSchemeEntry(Proto_.self().permissions(), &Permissions_);
        PermissionToSchemeEntry(Proto_.self().effective_permissions(), &EffectivePermissions_);

        std::optional<TValue> leftValue;
        for (const auto& bound : Proto_.shard_key_bounds()) {
            std::optional<TKeyBound> fromBound = leftValue
                ? TKeyBound::Inclusive(*leftValue)
                : std::optional<TKeyBound>();

            TValue value(TType(bound.type()), bound.value());
            const TKeyBound& toBound = TKeyBound::Exclusive(value);

            Ranges_.emplace_back(TKeyRange(fromBound, toBound));
            leftValue = value;
        }

        for (const auto& shardStats : Proto_.table_stats().partition_stats()) {
            PartitionStats_.emplace_back(TPartitionStats{ shardStats.rows_estimate(), shardStats.store_size(), shardStats.leader_node_id() });
        }

        TableStats.Rows = Proto_.table_stats().rows_estimate();
        TableStats.Size = Proto_.table_stats().store_size();
        TableStats.Partitions = Proto_.table_stats().partitions();

        TableStats.ModificationTime = ProtobufTimestampToTInstant(Proto_.table_stats().modification_time());
        TableStats.CreationTime = ProtobufTimestampToTInstant(Proto_.table_stats().creation_time());

        if (describeSettings.WithKeyShardBoundary_) {
            Ranges_.emplace_back(TKeyRange(
                leftValue ? TKeyBound::Inclusive(*leftValue) : std::optional<TKeyBound>(),
                std::optional<TKeyBound>()));
        }
    }

    struct TCreateTableRequestTag {}; // to avoid delegation cycle

    TImpl(const Ydb::Table::CreateTableRequest& request, TCreateTableRequestTag)
        : TImpl(request)
    {
        if (!request.compaction_policy().empty()) {
            SetCompactionPolicy(request.compaction_policy());
        }

        switch (request.partitions_case()) {
            case Ydb::Table::CreateTableRequest::kUniformPartitions:
                SetUniformPartitions(request.uniform_partitions());
                break;

            case Ydb::Table::CreateTableRequest::kPartitionAtKeys: {
                SetPartitionAtKeys(TExplicitPartitions::FromProto(request.partition_at_keys()));
                break;
            }

            default:
                break;
        }
    }

    TImpl() = default;

    const Ydb::Table::DescribeTableResult& GetProto() const {
        return Proto_;
    }

    void AddColumn(const std::string& name, const Ydb::Type& type, const std::string& family, std::optional<bool> notNull, std::optional<TSequenceDescription> sequenceDescription) {
        Columns_.emplace_back(name, type, family, notNull, std::move(sequenceDescription));
    }

    void SetPrimaryKeyColumns(const std::vector<std::string>& primaryKeyColumns) {
        PrimaryKey_ = primaryKeyColumns;
    }

    void AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns) {
        Indexes_.emplace_back(TIndexDescription(indexName, type, indexColumns));
    }

    void AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
        Indexes_.emplace_back(TIndexDescription(indexName, type, indexColumns, dataColumns));
    }

    void AddSecondaryIndex(const TIndexDescription& indexDescription) {
        Indexes_.emplace_back(indexDescription);
    }

    void AddMultiColumnStatistics(const TMultiColumnStatisticsDescription& statisticsDescription) {
        MultiColumnStatistics_.emplace_back(statisticsDescription);
    }

    void AddVectorKMeansTreeIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings) {
        Indexes_.emplace_back(TIndexDescription(indexName, type, indexColumns, {}, {}, indexSettings));
    }

    void AddVectorKMeansTreeIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings) {
        Indexes_.emplace_back(TIndexDescription(indexName, type, indexColumns, dataColumns, {}, indexSettings));
    }

    void AddFulltextIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings) {
        Indexes_.emplace_back(TIndexDescription(indexName, type, indexColumns, {}, {}, indexSettings));
    }

    void AddFulltextIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings) {
        Indexes_.emplace_back(TIndexDescription(indexName, type, indexColumns, dataColumns, {}, indexSettings));
    }

    void AddChangefeed(const std::string& name, EChangefeedMode mode, EChangefeedFormat format) {
        Changefeeds_.emplace_back(name, mode, format);
    }

    void SetTtlSettings(TTtlSettings&& settings) {
        TtlSettings_ = std::move(settings);
    }

    void SetTtlSettings(const TTtlSettings& settings) {
        TtlSettings_ = settings;
    }

    void SetStorageSettings(const TStorageSettings& settings) {
        StorageSettings_ = settings;
        HasStorageSettings_ = true;
    }

    void AddColumnFamily(const TColumnFamilyDescription& desc) {
        ColumnFamilies_.emplace_back(desc);
    }

    void AddAttribute(const std::string& key, const std::string& value) {
        Attributes_[key] = value;
    }

    void SetAttributes(const std::unordered_map<std::string, std::string>& attrs) {
        Attributes_ = attrs;
    }

    void SetAttributes(std::unordered_map<std::string, std::string>&& attrs) {
        Attributes_ = std::move(attrs);
    }

    void SetCompactionPolicy(const std::string& name) {
        CompactionPolicy_ = name;
    }

    void SetUniformPartitions(uint64_t partitionsCount) {
        UniformPartitions_ = partitionsCount;
    }

    void SetPartitionAtKeys(const TExplicitPartitions& keys) {
        PartitionAtKeys_ = keys;
    }

    void SetPartitioningSettings(const TPartitioningSettings& settings) {
        PartitioningSettings_ = settings;
        HasPartitioningSettings_ = true;
    }

    void SetKeyBloomFilter(bool enabled) {
        KeyBloomFilter_ = enabled;
    }

    void SetReadReplicasSettings(TReadReplicasSettings::EMode mode, uint64_t readReplicasCount) {
        ReadReplicasSettings_ = TReadReplicasSettings(mode, readReplicasCount);
    }

    /**
     * Set the metrics configuration for the given table.
     *
     * @param[in] metricsLevel The metrics level
     */
    void SetMetricsSettings(TMetricsSettings::EMetricsLevel metricsLevel) {
        MetricsSettings_ = TMetricsSettings(metricsLevel);
    }

    void SetStoreType(EStoreType type) {
        StoreType_ = type;
    }

    const std::vector<std::string>& GetPrimaryKeyColumns() const {
        return PrimaryKey_;
    }

    const std::vector<TTableColumn>& GetColumns() const {
        return Columns_;
    }

    const std::unordered_map<std::string, Ydb::TypedValue>& GetLiteralDefaults() const {
        return LiteralDefaults_;
    }

    const std::vector<TIndexDescription>& GetIndexDescriptions() const {
        return Indexes_;
    }

    const std::vector<TMultiColumnStatisticsDescription>& GetMultiColumnStatisticsDescriptions() const {
        return MultiColumnStatistics_;
    }

    const std::vector<TChangefeedDescription>& GetChangefeedDescriptions() const {
        return Changefeeds_;
    }

    const std::optional<TTtlSettings>& GetTtlSettings() const {
        return TtlSettings_;
    }

    EStoreType GetStoreType() const {
        return StoreType_;
    }

    const std::string& GetOwner() const {
        return Owner_;
    }

    const std::vector<NScheme::TPermissions>& GetPermissions() const {
        return Permissions_;
    }

    const std::vector<NScheme::TPermissions>& GetEffectivePermissions() const {
        return EffectivePermissions_;
    }

    bool GetInterruptInheritance() const {
        return InterruptInheritance_;
    }

    const std::vector<TKeyRange>& GetKeyRanges() const {
        return Ranges_;
    }

    const std::vector<TPartitionStats>& GetPartitionStats() const {
        return PartitionStats_;
    }

    const TTableStats& GetTableStats() const {
        return TableStats;
    }

    bool HasStorageSettings() const {
        return HasStorageSettings_;
    }

    const TStorageSettings& GetStorageSettings() const {
        return StorageSettings_;
    }

    const std::vector<TColumnFamilyDescription>& GetColumnFamilies() const {
        return ColumnFamilies_;
    }

    const std::unordered_map<std::string, std::string>& GetAttributes() const {
        return Attributes_;
    }

    const std::string& GetCompactionPolicy() const {
        return CompactionPolicy_;
    }

    const std::optional<uint64_t>& GetUniformPartitions() const {
        return UniformPartitions_;
    }

    const std::optional<TExplicitPartitions>& GetPartitionAtKeys() const {
        return PartitionAtKeys_;
    }

    bool HasPartitioningSettings() const {
        return HasPartitioningSettings_;
    }

    const TPartitioningSettings& GetPartitioningSettings() const {
        return PartitioningSettings_;
    }

    std::optional<bool> GetKeyBloomFilter() const {
        return KeyBloomFilter_;
    }

    const std::optional<TReadReplicasSettings>& GetReadReplicasSettings() const {
        return ReadReplicasSettings_;
    }

    /**
     * Return the metrics configuration for the given table.
     *
     * @return The metrics configuration
     */
    const std::optional<TMetricsSettings>& GetMetricsSettings() const {
        return MetricsSettings_;
    }

private:
    Ydb::Table::DescribeTableResult Proto_;
    TStorageSettings StorageSettings_;
    std::vector<std::string> PrimaryKey_;
    std::vector<TTableColumn> Columns_;
    std::unordered_map<std::string, Ydb::TypedValue> LiteralDefaults_;
    std::vector<TIndexDescription> Indexes_;
    std::vector<TMultiColumnStatisticsDescription> MultiColumnStatistics_;
    std::vector<TChangefeedDescription> Changefeeds_;
    std::optional<TTtlSettings> TtlSettings_;
    std::string Owner_;
    bool InterruptInheritance_ = false;
    std::vector<NScheme::TPermissions> Permissions_;
    std::vector<NScheme::TPermissions> EffectivePermissions_;
    std::vector<TKeyRange> Ranges_;
    std::vector<TPartitionStats> PartitionStats_;
    TTableStats TableStats;
    std::vector<TColumnFamilyDescription> ColumnFamilies_;
    std::unordered_map<std::string, std::string> Attributes_;
    std::string CompactionPolicy_;
    std::optional<uint64_t> UniformPartitions_;
    std::optional<TExplicitPartitions> PartitionAtKeys_;
    TPartitioningSettings PartitioningSettings_;
    std::optional<bool> KeyBloomFilter_;
    std::optional<TReadReplicasSettings> ReadReplicasSettings_;
    std::optional<TMetricsSettings> MetricsSettings_;
    bool HasStorageSettings_ = false;
    bool HasPartitioningSettings_ = false;
    EStoreType StoreType_ = EStoreType::Row;
};

TTableDescription::TTableDescription()
    : Impl_(new TImpl)
{
}

TTableDescription::TTableDescription(Ydb::Table::DescribeTableResult&& desc,
    const TDescribeTableSettings& describeSettings)
    : Impl_(new TImpl(std::move(desc), describeSettings))
{
}

TTableDescription::TTableDescription(const Ydb::Table::CreateTableRequest& request)
    : Impl_(new TImpl(request, TImpl::TCreateTableRequestTag()))
{
}

const std::vector<std::string>& TTableDescription::GetPrimaryKeyColumns() const {
    return Impl_->GetPrimaryKeyColumns();
}

std::vector<TColumn> TTableDescription::GetColumns() const {
    // Conversion to TColumn for API compatibility
    const auto& columns = Impl_->GetColumns();
    std::vector<TColumn> legacy;
    legacy.reserve(columns.size());
    for (const auto& column : columns) {
        legacy.emplace_back(column.Name, column.Type);
    }
    return legacy;
}

std::vector<TTableColumn> TTableDescription::GetTableColumns() const {
    return Impl_->GetColumns();
}

std::vector<TIndexDescription> TTableDescription::GetIndexDescriptions() const {
    return Impl_->GetIndexDescriptions();
}

std::vector<TMultiColumnStatisticsDescription> TTableDescription::GetMultiColumnStatisticsDescriptions() const {
    return Impl_->GetMultiColumnStatisticsDescriptions();
}

std::vector<TChangefeedDescription> TTableDescription::GetChangefeedDescriptions() const {
    return Impl_->GetChangefeedDescriptions();
}

std::optional<TTtlSettings> TTableDescription::GetTtlSettings() const {
    return Impl_->GetTtlSettings();
}

std::optional<std::string> TTableDescription::GetTiering() const {
    return std::nullopt;
}

EStoreType TTableDescription::GetStoreType() const {
    return Impl_->GetStoreType();
}

const std::string& TTableDescription::GetOwner() const {
    return Impl_->GetOwner();
}

const std::vector<NScheme::TPermissions>& TTableDescription::GetPermissions() const {
    return Impl_->GetPermissions();
}

const std::vector<NScheme::TPermissions>& TTableDescription::GetEffectivePermissions() const {
    return Impl_->GetEffectivePermissions();
}

bool TTableDescription::GetInterruptInheritance() const {
    return Impl_->GetInterruptInheritance();
}

const std::vector<TKeyRange>& TTableDescription::GetKeyRanges() const {
    return Impl_->GetKeyRanges();
}

void TTableDescription::AddColumn(const std::string& name, const Ydb::Type& type, const std::string& family, std::optional<bool> notNull, std::optional<TSequenceDescription> sequenceDescription) {
    Impl_->AddColumn(name, type, family, notNull, std::move(sequenceDescription));
}

void TTableDescription::SetPrimaryKeyColumns(const std::vector<std::string>& primaryKeyColumns) {
    Impl_->SetPrimaryKeyColumns(primaryKeyColumns);
}

void TTableDescription::AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns) {
    Impl_->AddSecondaryIndex(indexName, type, indexColumns);
}

void TTableDescription::AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    Impl_->AddSecondaryIndex(indexName, type, indexColumns, dataColumns);
}

void TTableDescription::AddSecondaryIndex(const TIndexDescription& indexDescription) {
    Impl_->AddSecondaryIndex(indexDescription);
}

void TTableDescription::AddMultiColumnStatistics(const TMultiColumnStatisticsDescription& statisticsDescription) {
    Impl_->AddMultiColumnStatistics(statisticsDescription);
}

void TTableDescription::AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalSync, indexColumns);
}

void TTableDescription::AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalSync, indexColumns, dataColumns);
}

void TTableDescription::AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalAsync, indexColumns);
}

void TTableDescription::AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalAsync, indexColumns, dataColumns);
}

void TTableDescription::AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalUnique, indexColumns);
}

void TTableDescription::AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalUnique, indexColumns, dataColumns);
}

void TTableDescription::AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings) {
    Impl_->AddVectorKMeansTreeIndex(indexName, EIndexType::GlobalVectorKMeansTree, indexColumns, indexSettings);
}

void TTableDescription::AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings) {
    Impl_->AddVectorKMeansTreeIndex(indexName, EIndexType::GlobalVectorKMeansTree, indexColumns, dataColumns, indexSettings);
}

void TTableDescription::AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings) {
    Impl_->AddVectorKMeansTreeIndex(indexName, EIndexType::GlobalHnsw, indexColumns, indexSettings);
}

void TTableDescription::AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings) {
    Impl_->AddVectorKMeansTreeIndex(indexName, EIndexType::GlobalHnsw, indexColumns, dataColumns, indexSettings);
}

void TTableDescription::AddFulltextIndex(const std::string& indexName, EIndexType indexType, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings) {
    Impl_->AddFulltextIndex(indexName, indexType, indexColumns, indexSettings);
}

void TTableDescription::AddFulltextIndex(const std::string& indexName, EIndexType indexType, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings) {
    Impl_->AddFulltextIndex(indexName, indexType, indexColumns, dataColumns, indexSettings);
}

void TTableDescription::AddJsonIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalJson, indexColumns);
}

void TTableDescription::AddJsonIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    AddSecondaryIndex(indexName, EIndexType::GlobalJson, indexColumns, dataColumns);
}

void TTableDescription::AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    AddSyncSecondaryIndex(indexName, indexColumns);
}

void TTableDescription::AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    AddSyncSecondaryIndex(indexName, indexColumns, dataColumns);
}

void TTableDescription::SetTtlSettings(TTtlSettings&& settings) {
    Impl_->SetTtlSettings(std::move(settings));
}

void TTableDescription::SetTtlSettings(const TTtlSettings& settings) {
    Impl_->SetTtlSettings(settings);
}

void TTableDescription::SetStorageSettings(const TStorageSettings& settings) {
    Impl_->SetStorageSettings(settings);
}

void TTableDescription::AddColumnFamily(const TColumnFamilyDescription& desc) {
    Impl_->AddColumnFamily(desc);
}

void TTableDescription::AddAttribute(const std::string& key, const std::string& value) {
    Impl_->AddAttribute(key, value);
}

void TTableDescription::SetAttributes(const std::unordered_map<std::string, std::string>& attrs) {
    Impl_->SetAttributes(attrs);
}

void TTableDescription::SetAttributes(std::unordered_map<std::string, std::string>&& attrs) {
    Impl_->SetAttributes(std::move(attrs));
}

void TTableDescription::SetCompactionPolicy(const std::string& name) {
    Impl_->SetCompactionPolicy(name);
}

void TTableDescription::SetUniformPartitions(uint64_t partitionsCount) {
    Impl_->SetUniformPartitions(partitionsCount);
}

void TTableDescription::SetPartitionAtKeys(const TExplicitPartitions& keys) {
    Impl_->SetPartitionAtKeys(keys);
}

void TTableDescription::SetPartitioningSettings(const TPartitioningSettings& settings) {
    Impl_->SetPartitioningSettings(settings);
}

void TTableDescription::SetKeyBloomFilter(bool enabled) {
    Impl_->SetKeyBloomFilter(enabled);
}

void TTableDescription::SetReadReplicasSettings(TReadReplicasSettings::EMode mode, uint64_t readReplicasCount) {
    Impl_->SetReadReplicasSettings(mode, readReplicasCount);
}

void TTableDescription::SetMetricsSettings(TMetricsSettings::EMetricsLevel metricsLevel) {
    Impl_->SetMetricsSettings(metricsLevel);
}

void TTableDescription::SetStoreType(EStoreType type) {
    Impl_->SetStoreType(type);
}

const std::vector<TPartitionStats>& TTableDescription::GetPartitionStats() const {
    return Impl_->GetPartitionStats();
}

TInstant TTableDescription::GetModificationTime() const {
    return Impl_->GetTableStats().ModificationTime;
}

TInstant TTableDescription::GetCreationTime() const {
    return Impl_->GetTableStats().CreationTime;
}

uint64_t TTableDescription::GetTableSize() const {
    return Impl_->GetTableStats().Size;
}

uint64_t TTableDescription::GetTableRows() const {
    return Impl_->GetTableStats().Rows;
}

uint64_t TTableDescription::GetPartitionsCount() const {
    return Impl_->GetTableStats().Partitions;
}

const TStorageSettings& TTableDescription::GetStorageSettings() const {
    return Impl_->GetStorageSettings();
}

const std::vector<TColumnFamilyDescription>& TTableDescription::GetColumnFamilies() const {
    return Impl_->GetColumnFamilies();
}

const std::unordered_map<std::string, std::string>& TTableDescription::GetAttributes() const {
    return Impl_->GetAttributes();
}

const TPartitioningSettings& TTableDescription::GetPartitioningSettings() const {
    return Impl_->GetPartitioningSettings();
}

std::optional<bool> TTableDescription::GetKeyBloomFilter() const {
    return Impl_->GetKeyBloomFilter();
}

std::optional<TReadReplicasSettings> TTableDescription::GetReadReplicasSettings() const {
    return Impl_->GetReadReplicasSettings();
}

std::optional<TMetricsSettings> TTableDescription::GetMetricsSettings() const {
    return Impl_->GetMetricsSettings();
}

const Ydb::Table::DescribeTableResult& TTableDescription::GetProto() const {
    return Impl_->GetProto();
}

void TTableDescription::SerializeTo(Ydb::Table::CreateTableRequest& request) const {
    const auto& literalDefaults = Impl_->GetLiteralDefaults();
    for (const auto& column : Impl_->GetColumns()) {
        auto& protoColumn = *request.add_columns();
        protoColumn.set_name(TStringType{column.Name});
        protoColumn.mutable_type()->CopyFrom(TProtoAccessor::GetProto(column.Type));
        protoColumn.set_family(TStringType{column.Family});
        if (column.NotNull.has_value()) {
            protoColumn.set_not_null(column.NotNull.value());
        }
        if (const auto it = literalDefaults.find(column.Name); it != literalDefaults.end()) {
            protoColumn.mutable_from_literal()->CopyFrom(it->second);
        } else if (column.SequenceDescription.has_value()) {
            const auto& sequence = *column.SequenceDescription;
            auto* fromSequence = protoColumn.mutable_from_sequence();
            fromSequence->set_name(sequence.Name.empty() ? "_serial_column_" + column.Name : sequence.Name);
            if (sequence.MinValue) {
                fromSequence->set_min_value(*sequence.MinValue);
            }
            if (sequence.MaxValue) {
                fromSequence->set_max_value(*sequence.MaxValue);
            }
            if (sequence.StartValue) {
                fromSequence->set_start_value(*sequence.StartValue);
            }
            if (sequence.Cache) {
                fromSequence->set_cache(*sequence.Cache);
            }
            if (sequence.Increment) {
                fromSequence->set_increment(*sequence.Increment);
            }
            if (sequence.Cycle) {
                fromSequence->set_cycle(*sequence.Cycle);
            }
            if (sequence.DataType) {
                fromSequence->mutable_data_type()->CopyFrom(sequence.DataType->GetProto());
            }
            if (sequence.SetVal.has_value()) {
                auto* setVal = fromSequence->mutable_set_val();
                setVal->set_next_value(sequence.SetVal->NextValue);
                setVal->set_next_used(sequence.SetVal->NextUsed);
            }
        }
    }

    for (const auto& pk : Impl_->GetPrimaryKeyColumns()) {
        request.add_primary_key(TStringType{pk});
    }

    for (const auto& index : Impl_->GetIndexDescriptions()) {
        index.SerializeTo(*request.add_indexes());
    }

    for (const auto& statistics : Impl_->GetMultiColumnStatisticsDescriptions()) {
        statistics.SerializeTo(*request.add_statistics());
    }

    if (const auto& ttl = Impl_->GetTtlSettings()) {
        ttl->SerializeTo(*request.mutable_ttl_settings());
    }

    if (Impl_->GetStoreType() == EStoreType::Column) {
        request.set_store_type(Ydb::Table::StoreType::STORE_TYPE_COLUMN);
    }

    if (Impl_->HasStorageSettings()) {
        request.mutable_storage_settings()->CopyFrom(Impl_->GetStorageSettings().GetProto());
    }

    for (const auto& family : Impl_->GetColumnFamilies()) {
        auto* f = request.add_column_families();
        f->CopyFrom(family.GetProto());
    }

    for (const auto& [key, value] : Impl_->GetAttributes()) {
        (*request.mutable_attributes())[key] = value;
    }

    if (!Impl_->GetCompactionPolicy().empty()) {
        request.set_compaction_policy(TStringType{Impl_->GetCompactionPolicy()});
    }

    if (const auto& uniformPartitions = Impl_->GetUniformPartitions()) {
        request.set_uniform_partitions(uniformPartitions.value());
    }

    if (const auto& partitionAtKeys = Impl_->GetPartitionAtKeys()) {
        partitionAtKeys->SerializeTo(*request.mutable_partition_at_keys());
    } else if (Impl_->GetProto().shard_key_bounds_size()) {
        request.mutable_partition_at_keys()->mutable_split_points()->CopyFrom(Impl_->GetProto().shard_key_bounds());
    }

    if (Impl_->HasPartitioningSettings()) {
        request.mutable_partitioning_settings()->CopyFrom(Impl_->GetPartitioningSettings().GetProto());
    }

    if (auto keyBloomFilter = Impl_->GetKeyBloomFilter()) {
        if (keyBloomFilter.value()) {
            request.set_key_bloom_filter(Ydb::FeatureFlag::ENABLED);
        } else {
            request.set_key_bloom_filter(Ydb::FeatureFlag::DISABLED);
        }
    }

    if (const auto& settings = Impl_->GetReadReplicasSettings()) {
        settings->SerializeTo(*request.mutable_read_replicas_settings());
    }

    if (const auto& settings = Impl_->GetMetricsSettings()) {
        settings->SerializeTo(*request.mutable_metrics_settings());
    }
}

////////////////////////////////////////////////////////////////////////////////

class TStorageSettingsBuilder::TImpl {
public:
    Ydb::Table::StorageSettings Proto;
};

TStorageSettingsBuilder::TStorageSettingsBuilder()
    : Impl_(new TImpl)
{ }

TStorageSettingsBuilder::~TStorageSettingsBuilder() { }

TStorageSettingsBuilder& TStorageSettingsBuilder::SetTabletCommitLog0(const std::string& media) {
    Impl_->Proto.mutable_tablet_commit_log0()->set_media(TStringType{media});
    return *this;
}

TStorageSettingsBuilder& TStorageSettingsBuilder::SetTabletCommitLog1(const std::string& media) {
    Impl_->Proto.mutable_tablet_commit_log1()->set_media(TStringType{media});
    return *this;
}

TStorageSettingsBuilder& TStorageSettingsBuilder::SetExternal(const std::string& media) {
    Impl_->Proto.mutable_external()->set_media(TStringType{media});
    return *this;
}

TStorageSettingsBuilder& TStorageSettingsBuilder::SetStoreExternalBlobs(bool enabled) {
    Impl_->Proto.set_store_external_blobs(
        enabled ? Ydb::FeatureFlag::ENABLED : Ydb::FeatureFlag::DISABLED);
    return *this;
}

TStorageSettingsBuilder& TStorageSettingsBuilder::SetExternalDataChannelsCount(uint32_t count) {
    Impl_->Proto.set_external_data_channels_count(count);
    return *this;
}

TStorageSettings TStorageSettingsBuilder::Build() const {
    return TStorageSettings(Impl_->Proto);
}

////////////////////////////////////////////////////////////////////////////////

class TPartitioningSettingsBuilder::TImpl {
public:
    Ydb::Table::PartitioningSettings Proto;
};

TPartitioningSettingsBuilder::TPartitioningSettingsBuilder()
    : Impl_(new TImpl)
{ }

TPartitioningSettingsBuilder::~TPartitioningSettingsBuilder() { }

TPartitioningSettingsBuilder& TPartitioningSettingsBuilder::SetPartitioningBySize(bool enabled) {
    Impl_->Proto.set_partitioning_by_size(
        enabled ? Ydb::FeatureFlag::ENABLED : Ydb::FeatureFlag::DISABLED);
    return *this;
}

TPartitioningSettingsBuilder& TPartitioningSettingsBuilder::SetPartitioningByLoad(bool enabled) {
    Impl_->Proto.set_partitioning_by_load(
        enabled ? Ydb::FeatureFlag::ENABLED : Ydb::FeatureFlag::DISABLED);
    return *this;
}

TPartitioningSettingsBuilder& TPartitioningSettingsBuilder::SetPartitionSizeMb(uint64_t sizeMb) {
    Impl_->Proto.set_partition_size_mb(sizeMb);
    return *this;
}

TPartitioningSettingsBuilder& TPartitioningSettingsBuilder::SetMinPartitionsCount(uint64_t count) {
    Impl_->Proto.set_min_partitions_count(count);
    return *this;
}

TPartitioningSettingsBuilder& TPartitioningSettingsBuilder::SetMaxPartitionsCount(uint64_t count) {
    Impl_->Proto.set_max_partitions_count(count);
    return *this;
}

TPartitioningSettings TPartitioningSettingsBuilder::Build() const {
    return TPartitioningSettings(Impl_->Proto);
}

////////////////////////////////////////////////////////////////////////////////

class TColumnFamilyBuilder::TImpl {
public:
    Ydb::Table::ColumnFamily Proto;
};

TColumnFamilyBuilder::TColumnFamilyBuilder(const std::string& name)
    : Impl_(new TImpl)
{
    Impl_->Proto.set_name(TStringType{name});
}

TColumnFamilyBuilder::~TColumnFamilyBuilder() { }

TColumnFamilyBuilder& TColumnFamilyBuilder::SetData(const std::string& media) {
    Impl_->Proto.mutable_data()->set_media(TStringType{media});
    return *this;
}

TColumnFamilyBuilder& TColumnFamilyBuilder::SetCompression(EColumnFamilyCompression compression) {
    switch (compression) {
        case EColumnFamilyCompression::None:
            Impl_->Proto.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_NONE);
            break;
        case EColumnFamilyCompression::LZ4:
            Impl_->Proto.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_LZ4);
            break;
        case EColumnFamilyCompression::ZSTD:
            Impl_->Proto.set_compression(Ydb::Table::ColumnFamily::COMPRESSION_ZSTD);
            break;
    }
    return *this;
}

TColumnFamilyBuilder& TColumnFamilyBuilder::SetCompressionLevel(std::int32_t level) {
    Impl_->Proto.set_compression_level(level);
    return *this;
}

TColumnFamilyBuilder& TColumnFamilyBuilder::SetCacheMode(EColumnFamilyCacheMode cacheMode) {
    switch (cacheMode) {
        case EColumnFamilyCacheMode::Regular:
            Impl_->Proto.set_cache_mode(Ydb::Table::ColumnFamily::CACHE_MODE_REGULAR);
            break;
        case EColumnFamilyCacheMode::InMemory:
            Impl_->Proto.set_cache_mode(Ydb::Table::ColumnFamily::CACHE_MODE_IN_MEMORY);
            break;
    }
    return *this;
}

TColumnFamilyBuilder& TColumnFamilyBuilder::SetKeepInMemory(bool enabled) {
    Impl_->Proto.set_keep_in_memory(enabled ? Ydb::FeatureFlag::ENABLED : Ydb::FeatureFlag::DISABLED);
    return *this;
}

TColumnFamilyDescription TColumnFamilyBuilder::Build() const {
    return TColumnFamilyDescription(Impl_->Proto);
}

////////////////////////////////////////////////////////////////////////////////

TTableBuilder& TTableBuilder::SetStoreType(EStoreType type) {
    TableDescription_.SetStoreType(type);
    return *this;
}

TTableBuilder& TTableBuilder::AddNullableColumn(const std::string& name, const EPrimitiveType& type, const std::string& family) {
    auto columnType = TTypeBuilder()
        .BeginOptional()
            .Primitive(type)
        .EndOptional()
        .Build();

    TableDescription_.AddColumn(name, TProtoAccessor::GetProto(columnType), family, false, std::nullopt);
    return *this;
}

TTableBuilder& TTableBuilder::AddNullableColumn(const std::string& name, const TDecimalType& type, const std::string& family) {
    auto columnType = TTypeBuilder()
        .BeginOptional()
            .Decimal(type)
        .EndOptional()
        .Build();
    TableDescription_.AddColumn(name, TProtoAccessor::GetProto(columnType), family, false, std::nullopt);
    return *this;
}

TTableBuilder& TTableBuilder::AddNullableColumn(const std::string& name, const TPgType& type, const std::string& family) {
    auto columnType = TTypeBuilder()
        .Pg(type)
        .Build();

    TableDescription_.AddColumn(name, TProtoAccessor::GetProto(columnType), family, false, std::nullopt);
    return *this;
}

TTableBuilder& TTableBuilder::AddNonNullableColumn(const std::string& name, const EPrimitiveType& type, const std::string& family) {
    auto columnType = TTypeBuilder()
        .Primitive(type)
        .Build();

    TableDescription_.AddColumn(name, TProtoAccessor::GetProto(columnType), family, true, std::nullopt);
    return *this;
}

TTableBuilder& TTableBuilder::AddNonNullableColumn(const std::string& name, const TDecimalType& type, const std::string& family) {
    auto columnType = TTypeBuilder()
        .Decimal(type)
        .Build();

    TableDescription_.AddColumn(name, TProtoAccessor::GetProto(columnType), family, true, std::nullopt);
    return *this;
}

TTableBuilder& TTableBuilder::AddNonNullableColumn(const std::string& name, const TPgType& type, const std::string& family) {
    auto columnType = TTypeBuilder()
        .Pg(type)
        .Build();

    TableDescription_.AddColumn(name, TProtoAccessor::GetProto(columnType), family, true, std::nullopt);
    return *this;
}

TTableBuilder& TTableBuilder::AddSerialColumn(const std::string& name, const EPrimitiveType& type, TSequenceDescription sequenceDescription, const std::string& family) {
    auto columnType = TTypeBuilder()
        .Primitive(type)
        .Build();

    TableDescription_.AddColumn(name, TProtoAccessor::GetProto(columnType), family, true, std::move(sequenceDescription));
    return *this;
}

TTableBuilder& TTableBuilder::SetPrimaryKeyColumns(const std::vector<std::string>& primaryKeyColumns) {
    TableDescription_.SetPrimaryKeyColumns(primaryKeyColumns);
    return *this;
}

TTableBuilder& TTableBuilder::SetPrimaryKeyColumn(const std::string& primaryKeyColumn) {
    TableDescription_.SetPrimaryKeyColumns(std::vector<std::string>{primaryKeyColumn});
    return *this;
}

TTableBuilder& TTableBuilder::AddSecondaryIndex(const TIndexDescription& indexDescription) {
    TableDescription_.AddSecondaryIndex(indexDescription);
    return *this;
}

TTableBuilder& TTableBuilder::AddMultiColumnStatistics(const TMultiColumnStatisticsDescription& statisticsDescription) {
    TableDescription_.AddMultiColumnStatistics(statisticsDescription);
    return *this;
}

TTableBuilder& TTableBuilder::AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    TableDescription_.AddSecondaryIndex(indexName, type, indexColumns, dataColumns);
    return *this;
}

TTableBuilder& TTableBuilder::AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns) {
    TableDescription_.AddSecondaryIndex(indexName, type, indexColumns);
    return *this;
}

TTableBuilder& TTableBuilder::AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::string& indexColumn) {
    TableDescription_.AddSecondaryIndex(indexName, type, std::vector<std::string>{indexColumn});
    return *this;
}

TTableBuilder& TTableBuilder::AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalSync, indexColumns, dataColumns);
}

TTableBuilder& TTableBuilder::AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalSync, indexColumns);
}

TTableBuilder& TTableBuilder::AddSyncSecondaryIndex(const std::string& indexName, const std::string& indexColumn) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalSync, indexColumn);
}

TTableBuilder& TTableBuilder::AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalAsync, indexColumns, dataColumns);
}

TTableBuilder& TTableBuilder::AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalAsync, indexColumns);
}

TTableBuilder& TTableBuilder::AddAsyncSecondaryIndex(const std::string& indexName, const std::string& indexColumn) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalAsync, indexColumn);
}

TTableBuilder& TTableBuilder::AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    return AddSyncSecondaryIndex(indexName, indexColumns, dataColumns);
}

TTableBuilder& TTableBuilder::AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    return AddSyncSecondaryIndex(indexName, indexColumns);
}

TTableBuilder& TTableBuilder::AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalUnique, indexColumns, dataColumns);
}

TTableBuilder& TTableBuilder::AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns) {
    return AddSecondaryIndex(indexName, EIndexType::GlobalUnique, indexColumns);
}

TTableBuilder& TTableBuilder::AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings) {
    TableDescription_.AddVectorKMeansTreeIndex(indexName, indexColumns, dataColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings) {
    TableDescription_.AddVectorKMeansTreeIndex(indexName, indexColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings) {
    TableDescription_.AddHnswIndex(indexName, indexColumns, dataColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings) {
    TableDescription_.AddHnswIndex(indexName, indexColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddFulltextIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings) {
    TableDescription_.AddFulltextIndex(indexName, EIndexType::GlobalFulltextPlain, indexColumns, dataColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddFulltextIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings) {
    TableDescription_.AddFulltextIndex(indexName, EIndexType::GlobalFulltextPlain, indexColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddFulltextRelevanceIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings) {
    TableDescription_.AddFulltextIndex(indexName, EIndexType::GlobalFulltextRelevance, indexColumns, dataColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddFulltextRelevanceIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings) {
    TableDescription_.AddFulltextIndex(indexName, EIndexType::GlobalFulltextRelevance, indexColumns, indexSettings);
    return *this;
}

TTableBuilder& TTableBuilder::AddSecondaryIndex(const std::string& indexName, const std::string& indexColumn) {
    return AddSyncSecondaryIndex(indexName, indexColumn);
}

TTableBuilder& TTableBuilder::SetTtlSettings(TTtlSettings&& settings) {
    TableDescription_.SetTtlSettings(std::move(settings));
    return *this;
}

TTableBuilder& TTableBuilder::SetTtlSettings(const TTtlSettings& settings) {
    TableDescription_.SetTtlSettings(settings);
    return *this;
}

TTableBuilder& TTableBuilder::SetTtlSettings(const std::string& columnName, const TDuration& expireAfter) {
    return SetTtlSettings(TTtlSettings(columnName, expireAfter));
}

TTableBuilder& TTableBuilder::SetTtlSettings(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter) {
    return SetTtlSettings(TTtlSettings(columnName, columnUnit, expireAfter));
}

TTableBuilder& TTableBuilder::SetStorageSettings(const TStorageSettings& settings) {
    TableDescription_.SetStorageSettings(settings);
    return *this;
}

TTableBuilder& TTableBuilder::AddColumnFamily(const TColumnFamilyDescription& desc) {
    TableDescription_.AddColumnFamily(desc);
    return *this;
}

TTableBuilder& TTableBuilder::AddAttribute(const std::string& key, const std::string& value) {
    TableDescription_.AddAttribute(key, value);
    return *this;
}

TTableBuilder& TTableBuilder::SetAttributes(const std::unordered_map<std::string, std::string>& attrs) {
    TableDescription_.SetAttributes(attrs);
    return *this;
}

TTableBuilder& TTableBuilder::SetAttributes(std::unordered_map<std::string, std::string>&& attrs) {
    TableDescription_.SetAttributes(std::move(attrs));
    return *this;
}

TTableBuilder& TTableBuilder::SetCompactionPolicy(const std::string& name) {
    TableDescription_.SetCompactionPolicy(name);
    return *this;
}

TTableBuilder& TTableBuilder::SetUniformPartitions(uint64_t partitionsCount) {
    TableDescription_.SetUniformPartitions(partitionsCount);
    return *this;
}

TTableBuilder& TTableBuilder::SetPartitionAtKeys(const TExplicitPartitions& keys) {
    TableDescription_.SetPartitionAtKeys(keys);
    return *this;
}

TTableBuilder& TTableBuilder::SetPartitioningSettings(const TPartitioningSettings& settings) {
    TableDescription_.SetPartitioningSettings(settings);
    return *this;
}

TTableBuilder& TTableBuilder::SetKeyBloomFilter(bool enabled) {
    TableDescription_.SetKeyBloomFilter(enabled);
    return *this;
}

TTableBuilder& TTableBuilder::SetReadReplicasSettings(TReadReplicasSettings::EMode mode, uint64_t readReplicasCount) {
    TableDescription_.SetReadReplicasSettings(mode, readReplicasCount);
    return *this;
}

TTableBuilder& TTableBuilder::SetMetricsSettings(TMetricsSettings::EMetricsLevel metricsLevel) {
    TableDescription_.SetMetricsSettings(metricsLevel);
    return *this;
}

TTableDescription TTableBuilder::Build() {
    return TableDescription_;
}


TTablePartIterator::TTablePartIterator(
    std::shared_ptr<TReaderImpl> impl,
    TPlainStatus&& status)
    : TStatus(std::move(status))
    , ReaderImpl_(impl)
{}

TAsyncSimpleStreamPart<TResultSet> TTablePartIterator::ReadNext() {
    if (ReaderImpl_->IsFinished())
        RaiseError("Attempt to perform read on invalid or finished stream");
    return ReaderImpl_->ReadNext(ReaderImpl_);
}

TScanQueryPartIterator::TScanQueryPartIterator(
    std::shared_ptr<TReaderImpl> impl,
    TPlainStatus&& status)
    : TStatus(std::move(status))
    , ReaderImpl_(impl)
{}

TAsyncScanQueryPart TScanQueryPartIterator::ReadNext() {
    if (!ReaderImpl_ || ReaderImpl_->IsFinished()) {
        if (!IsSuccess())
            RaiseError(TStringBuilder() << "Attempt to perform read on an unsuccessful result "
                << GetIssues().ToString());
        RaiseError("Attempt to perform read on invalid or finished stream");
    }
    return ReaderImpl_->ReadNext(ReaderImpl_);
}

static bool IsSessionStatusRetriable(const TCreateSessionResult& res) {
    switch (res.GetStatus()) {
        case EStatus::OVERLOADED:
        // For CreateSession request we can retry some of transport errors
        // - endpoind will be pessimized and session will be created on the
        // another endpoint
        case EStatus::CLIENT_DEADLINE_EXCEEDED:
        case EStatus::CLIENT_RESOURCE_EXHAUSTED:
        case EStatus::TRANSPORT_UNAVAILABLE:
            return true;
        default:
            return false;
    }
}

TSessionInspectorFn TSession::TImpl::GetSessionInspector(
    NThreading::TPromise<TCreateSessionResult>& promise,
    std::shared_ptr<TTableClient::TImpl> client,
    const TCreateSessionSettings& settings,
    const TRpcRequestSettings& rpcSettings,
    ui32 counter, bool needUpdateActiveSessionCounter)
{
    return [promise, client, settings, rpcSettings, counter, needUpdateActiveSessionCounter](TAsyncCreateSessionResult future) mutable {
        Y_ASSERT(future.HasValue());
        auto session = future.ExtractValue();
        if (IsSessionStatusRetriable(session) && counter < client->GetSessionRetryLimit()) {
            counter++;
            client->CreateSession(settings, rpcSettings, false)
                .Subscribe(GetSessionInspector(
                    promise,
                    client,
                    settings,
                    rpcSettings,
                    counter,
                    needUpdateActiveSessionCounter)
                );
        } else {
            session.Session_.SessionImpl_->SetNeedUpdateActiveCounter(needUpdateActiveSessionCounter);
            promise.SetValue(std::move(session));
        }
    };
}

TTableClient::TTableClient(const TDriver& driver, const TClientSettings& settings)
    : Impl_(new TImpl(CreateInternalInterface(driver), settings)) {
    Impl_->StartPeriodicSessionPoolTask();
    Impl_->StartPeriodicHostScanTask();
    Impl_->InitStopper();
}

TAsyncCreateSessionResult TTableClient::CreateSession(const TCreateSessionSettings& settings) {
    // Returns standalone session
    auto rpcSettings = TRpcRequestSettings::Make(settings);
    rpcSettings.Header.push_back({NYdb::YDB_CLIENT_CAPABILITIES, NYdb::YDB_CLIENT_CAPABILITY_SESSION_BALANCER});
    return Impl_->CreateSession(settings, rpcSettings, true);
}

TAsyncCreateSessionResult TTableClient::GetSession(const TCreateSessionSettings& settings) {
    // Returns session from session pool
    return Impl_->GetSession(settings);
}

int64_t TTableClient::GetActiveSessionCount() const {
    return Impl_->GetActiveSessionCount();
}

int64_t TTableClient::GetActiveSessionsLimit() const {
    return Impl_->GetActiveSessionsLimit();
}

int64_t TTableClient::GetCurrentPoolSize() const {
    return Impl_->GetCurrentPoolSize();
}

namespace {
thread_local bool TableClientInRetryOperationContext = false;
} // namespace

bool TTableClient::GetInRetryOperationContext() const {
    return TableClientInRetryOperationContext;
}

void TTableClient::SetInRetryOperationContext(bool value) {
    TableClientInRetryOperationContext = value;
}

TTableBuilder TTableClient::GetTableBuilder() {
    return TTableBuilder();
}

TParamsBuilder TTableClient::GetParamsBuilder() const {
    return TParamsBuilder();
}

TTypeBuilder TTableClient::GetTypeBuilder() {
    return TTypeBuilder();
}

////////////////////////////////////////////////////////////////////////////////

TAsyncStatus TTableClient::RetryOperation(TOperationFunc&& operation, const TRetryOperationSettings& settings) {
    return NRetry::Async::Retry<true>(*this, std::move(operation), settings);
}

TAsyncStatus TTableClient::RetryOperation(TOperationWithoutSessionFunc&& operation, const TRetryOperationSettings& settings) {
    return NRetry::Async::Retry<false>(*this, std::move(operation), settings);
}

TStatus TTableClient::RetryOperationSync(const TOperationWithoutSessionSyncFunc& operation, const TRetryOperationSettings& settings) {
    return NRetry::Sync::Retry<false>(*this, operation, settings);
}

TStatus TTableClient::RetryOperationSync(const TOperationSyncFunc& operation, const TRetryOperationSettings& settings) {
    return NRetry::Sync::Retry<true>(*this, operation, settings);
}

NThreading::TFuture<void> TTableClient::Stop() {
    return Impl_->Stop();
}

TAsyncBulkUpsertResult TTableClient::BulkUpsert(const std::string& table, TValue&& rows,
                                                const TBulkUpsertSettings& settings)
{
    const auto retrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::True);
    if (!NRetry::IsRetryEnabled(retrySettings) || GetInRetryOperationContext()) {
        return NRetry::RunUnaryWithRetry(*this, retrySettings, [&](TDuration) {
            return Impl_->BulkUpsert(table, std::move(rows), settings);
        });
    }

    auto state = std::make_shared<NRetry::TBulkUpsertRetryState>(retrySettings);
    return NRetry::RunUnaryWithRetry(*this, retrySettings,
                                     [impl = Impl_, table, rows = std::move(rows), settings, state, firstAttempt = true](TDuration timeout) mutable {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         if (std::exchange(firstAttempt, false)) {
                                             opSettings.RetryRowsState_ = state;
                                             return impl->BulkUpsert(table, std::move(rows), opSettings);
                                         }
                                         opSettings.RetryRowsState_.reset();
                                         // Release each retry's copy with its request instead of accumulating
                                         // all attempts in the caller's arena.
                                         opSettings.Arena(nullptr);
                                         return impl->BulkUpsert(table, state->GetBackupCopy(), opSettings);
                                     });
}

TAsyncBulkUpsertResult TTableClient::BulkUpsert(const std::string& table, EDataFormat format,
        const std::string& data, const std::string& schema, const TBulkUpsertSettings& settings)
{
    const auto retrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::True);
    if (!NRetry::IsRetryEnabled(retrySettings) || GetInRetryOperationContext()) {
        return NRetry::RunUnaryWithRetry(*this, retrySettings, [&](TDuration) {
            return Impl_->BulkUpsert(table, format, data, schema, settings);
        });
    }

    return NRetry::RunUnaryWithRetry(*this, retrySettings,
                                     [impl = Impl_, table, format, data, schema, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->BulkUpsert(table, format, data, schema, opSettings);
                                     });
}

TAsyncReadRowsResult TTableClient::ReadRows(const std::string& table, TValue&& rows, const std::vector<std::string>& columns,
    const TReadRowsSettings& settings)
{
    const auto retrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::True);
    if (!NRetry::IsRetryEnabled(retrySettings) || GetInRetryOperationContext()) {
        return NRetry::RunUnaryWithRetry(*this, retrySettings, [&](TDuration) {
            return Impl_->ReadRows(table, std::move(rows), columns, settings);
        });
    }
    TValue keysCopy = std::move(rows);

    return NRetry::RunUnaryWithRetry(*this, retrySettings,
                                     [impl = Impl_, table, keysCopy = std::move(keysCopy), columns, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->ReadRows(table, TValue{keysCopy}, columns, opSettings);
                                     });
}

TAsyncScanQueryPartIterator TTableClient::StreamExecuteScanQuery(const std::string& query, const TParams& params,
    const TStreamExecScanQuerySettings& settings)
{
    return Impl_->StreamExecuteScanQuery(query, &params.GetProtoMap(), settings);
}

TAsyncScanQueryPartIterator TTableClient::StreamExecuteScanQuery(const std::string& query,
    const TStreamExecScanQuerySettings& settings)
{
    return Impl_->StreamExecuteScanQuery(query, nullptr, settings);
}

////////////////////////////////////////////////////////////////////////////////

static void ConvertCreateTableSettingsToProto(const TCreateTableSettings& settings, Ydb::Table::TableProfile* proto) {
    if (settings.PresetName_) {
        proto->set_preset_name(TStringType{settings.PresetName_.value()});
    }
    if (settings.ExecutionPolicy_) {
        proto->mutable_execution_policy()->set_preset_name(TStringType{settings.ExecutionPolicy_.value()});
    }
    if (settings.CompactionPolicy_) {
        proto->mutable_compaction_policy()->set_preset_name(TStringType{settings.CompactionPolicy_.value()});
    }
    if (settings.PartitioningPolicy_) {
        const auto& policy = settings.PartitioningPolicy_.value();
        if (policy.PresetName_) {
            proto->mutable_partitioning_policy()->set_preset_name(TStringType{policy.PresetName_.value()});
        }
        if (policy.AutoPartitioning_) {
            proto->mutable_partitioning_policy()->set_auto_partitioning(static_cast<Ydb::Table::PartitioningPolicy_AutoPartitioningPolicy>(policy.AutoPartitioning_.value()));
        }
        if (policy.UniformPartitions_) {
            proto->mutable_partitioning_policy()->set_uniform_partitions(policy.UniformPartitions_.value());
        }
        if (policy.ExplicitPartitions_) {
            auto* borders = proto->mutable_partitioning_policy()->mutable_explicit_partitions();
            for (const auto& splitPoint : policy.ExplicitPartitions_->SplitPoints_) {
                auto* border = borders->add_split_points();
                border->mutable_type()->CopyFrom(TProtoAccessor::GetProto(splitPoint.GetType()));
                border->mutable_value()->CopyFrom(TProtoAccessor::GetProto(splitPoint));
            }
        }
    }
    if (settings.StoragePolicy_) {
        const auto& policy = settings.StoragePolicy_.value();
        if (policy.PresetName_) {
            proto->mutable_storage_policy()->set_preset_name(TStringType{policy.PresetName_.value()});
        }
        if (policy.SysLog_) {
            proto->mutable_storage_policy()->mutable_syslog()->set_media(TStringType{policy.SysLog_.value()});
        }
        if (policy.Log_) {
            proto->mutable_storage_policy()->mutable_log()->set_media(TStringType{policy.Log_.value()});
        }
        if (policy.Data_) {
            proto->mutable_storage_policy()->mutable_data()->set_media(TStringType{policy.Data_.value()});
        }
        if (policy.External_) {
            proto->mutable_storage_policy()->mutable_external()->set_media(TStringType{policy.External_.value()});
        }
        for (const auto& familyPolicy : policy.ColumnFamilies_) {
            auto* familyProto = proto->mutable_storage_policy()->add_column_families();
            if (familyPolicy.Name_) {
                familyProto->set_name(TStringType{familyPolicy.Name_.value()});
            }
            if (familyPolicy.Data_) {
                familyProto->mutable_data()->set_media(TStringType{familyPolicy.Data_.value()});
            }
            if (familyPolicy.External_) {
                familyProto->mutable_external()->set_media(TStringType{familyPolicy.External_.value()});
            }
            if (familyPolicy.KeepInMemory_) {
                familyProto->set_keep_in_memory(
                    familyPolicy.KeepInMemory_.value()
                    ? Ydb::FeatureFlag_Status::FeatureFlag_Status_ENABLED
                    : Ydb::FeatureFlag_Status::FeatureFlag_Status_DISABLED
                );
            }
            if (familyPolicy.Compressed_) {
                familyProto->set_compression(familyPolicy.Compressed_.value()
                    ? Ydb::Table::ColumnFamilyPolicy::COMPRESSED
                    : Ydb::Table::ColumnFamilyPolicy::UNCOMPRESSED);
            }
        }
    }
    if (settings.ReplicationPolicy_) {
        const auto& policy = settings.ReplicationPolicy_.value();
        if (policy.PresetName_) {
            proto->mutable_replication_policy()->set_preset_name(TStringType{policy.PresetName_.value()});
        }
        if (policy.ReplicasCount_) {
            proto->mutable_replication_policy()->set_replicas_count(policy.ReplicasCount_.value());
        }
        if (policy.CreatePerAvailabilityZone_) {
            proto->mutable_replication_policy()->set_create_per_availability_zone(
                policy.CreatePerAvailabilityZone_.value()
                ? Ydb::FeatureFlag_Status::FeatureFlag_Status_ENABLED
                : Ydb::FeatureFlag_Status::FeatureFlag_Status_DISABLED
            );
        }
        if (policy.AllowPromotion_) {
            proto->mutable_replication_policy()->set_allow_promotion(
                policy.AllowPromotion_.value()
                ? Ydb::FeatureFlag_Status::FeatureFlag_Status_ENABLED
                : Ydb::FeatureFlag_Status::FeatureFlag_Status_DISABLED
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TSession::TSession(std::shared_ptr<TTableClient::TImpl> client, const std::string& sessionId, const std::string& endpointId, bool isOwnedBySessionPool)
    : Client_(client)
    , SessionImpl_(new TSession::TImpl(
            sessionId,
            endpointId,
            client->Settings_.UseQueryCache_,
            client->Settings_.QueryCacheSize_,
            isOwnedBySessionPool),
        TSession::TImpl::GetSmartDeleter(client))
{
    if (!endpointId.empty()) {
        Client_->LinkObjToEndpoint(SessionImpl_->GetEndpointKey(), SessionImpl_.get(), Client_.get());
    }
}

TSession::TSession(std::shared_ptr<TTableClient::TImpl> client, std::shared_ptr<TImpl> sessionid)
    : Client_(client)
    , SessionImpl_(sessionid)
{}

TFuture<TStatus> TSession::CreateTable(const std::string& path, TTableDescription&& tableDesc,
        const TCreateTableSettings& settings)
{
    auto rpcSettings = TRpcRequestSettings::Make(settings)
        .TryUpdateDeadline(GetPropagatedDeadline());

    auto request = MakeOperationRequest<Ydb::Table::CreateTableRequest>(settings);
    request.set_session_id(TStringType{SessionImpl_->GetId()});
    request.set_path(TStringType{path});

    tableDesc.SerializeTo(request);

    ConvertCreateTableSettingsToProto(settings, request.mutable_profile());

    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->CreateTable(std::move(request), rpcSettings),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TFuture<TStatus> TSession::DropTable(const std::string& path, const TDropTableSettings& settings) {
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->DropTable(*this, path, settings),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

static Ydb::Table::AlterTableRequest MakeAlterTableProtoRequest(
    const std::string& path, const TAlterTableSettings& settings, const std::string& sessionId)
{
    auto request = MakeOperationRequest<Ydb::Table::AlterTableRequest>(settings);
    request.set_session_id(TStringType{sessionId});
    request.set_path(TStringType{path});

    for (const auto& column : settings.AddColumns_) {
        auto& protoColumn = *request.add_add_columns();
        protoColumn.set_name(TStringType{column.Name});
        protoColumn.mutable_type()->CopyFrom(TProtoAccessor::GetProto(column.Type));
        protoColumn.set_family(TStringType{column.Family});
    }

    for (const auto& columnName : settings.DropColumns_) {
        request.add_drop_columns(TStringType{columnName});
    }

    for (const auto& alter : settings.AlterColumns_) {
        auto& protoAlter = *request.add_alter_columns();
        protoAlter.set_name(TStringType{alter.Name});
        protoAlter.set_family(TStringType{alter.Family});
    }

    for (const auto& addIndex : settings.AddIndexes_) {
        addIndex.SerializeTo(*request.add_add_indexes());
    }

    for (const auto& name : settings.DropIndexes_) {
        request.add_drop_indexes(TStringType{name});
    }

    for (const auto& rename : settings.RenameIndexes_) {
        SerializeTo(rename, *request.add_rename_indexes());
    }

    for (const auto& addChangefeed : settings.AddChangefeeds_) {
        addChangefeed.SerializeTo(*request.add_add_changefeeds());
    }

    for (const auto& name : settings.DropChangefeeds_) {
        request.add_drop_changefeeds(TStringType{name});
    }

    if (settings.AlterStorageSettings_) {
        request.mutable_alter_storage_settings()->CopyFrom(settings.AlterStorageSettings_->GetProto());
    }

    for (const auto& family : settings.AddColumnFamilies_) {
        request.add_add_column_families()->CopyFrom(family.GetProto());
    }

    for (const auto& family : settings.AlterColumnFamilies_) {
        request.add_alter_column_families()->CopyFrom(family.GetProto());
    }

    if (const auto& ttl = settings.GetAlterTtlSettings()) {
        switch (ttl->GetAction()) {
        case TAlterTtlSettings::EAction::Set:
            ttl->GetTtlSettings().SerializeTo(*request.mutable_set_ttl_settings());
            break;
        case TAlterTtlSettings::EAction::Drop:
            request.mutable_drop_ttl_settings();
            break;
        }
    }

    for (const auto& [key, value] : settings.AlterAttributes_) {
        (*request.mutable_alter_attributes())[key] = value;
    }

    if (!settings.SetCompactionPolicy_.empty()) {
        request.set_set_compaction_policy(TStringType{settings.SetCompactionPolicy_});
    }

    if (settings.AlterPartitioningSettings_) {
        request.mutable_alter_partitioning_settings()->CopyFrom(settings.AlterPartitioningSettings_->GetProto());
    }

    if (settings.SetKeyBloomFilter_.has_value()) {
        request.set_set_key_bloom_filter(
            settings.SetKeyBloomFilter_.value() ? Ydb::FeatureFlag::ENABLED : Ydb::FeatureFlag::DISABLED);
    }

    if (settings.SetReadReplicasSettings_.has_value()) {
        const auto& replSettings = settings.SetReadReplicasSettings_.value();
        replSettings.SerializeTo(*request.mutable_set_read_replicas_settings());
    }

    if (const auto& metricsSettings = settings.GetAlterMetricsSettings()) {
        switch (metricsSettings->GetAction()) {
        case TAlterMetricsSettings::EAction::Set:
            metricsSettings->GetMetricsSettings().SerializeTo(*request.mutable_set_metrics_settings());
            break;
        case TAlterMetricsSettings::EAction::Drop:
            request.mutable_drop_metrics_settings();
            break;
        }
    }

    if (settings.Compact_) {
        settings.Compact_->SerializeTo(*request.mutable_compact());
    }

    return request;
}

TAsyncStatus TSession::AlterTable(const std::string& path, const TAlterTableSettings& settings) {
    auto rpcSettings = TRpcRequestSettings::Make(settings)
        .TryUpdateDeadline(GetPropagatedDeadline());

    auto request = MakeAlterTableProtoRequest(path, settings, SessionImpl_->GetId());

    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->AlterTable(std::move(request), rpcSettings),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncOperation TSession::AlterTableLong(const std::string& path, const TAlterTableSettings& settings) {
    auto rpcSettings = TRpcRequestSettings::Make(settings)
        .TryUpdateDeadline(GetPropagatedDeadline());

    auto request = MakeAlterTableProtoRequest(path, settings, SessionImpl_->GetId());

    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->AlterTableLong(std::move(request), rpcSettings),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncStatus TSession::RenameTables(const std::vector<TRenameItem>& renameItems, const TRenameTablesSettings& settings) {
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->RenameTables(*this, renameItems, settings),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncStatus TSession::CopyTables(const std::vector<TCopyItem>& copyItems, const TCopyTablesSettings& settings) {
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->CopyTables(*this, copyItems, settings),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TFuture<TStatus> TSession::CopyTable(const std::string& src, const std::string& dst, const TCopyTableSettings& settings) {
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->CopyTable(*this, src, dst, settings),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncDescribeTableResult TSession::DescribeTable(const std::string& path, const TDescribeTableSettings& settings) {
    return Client_->DescribeTable(*this, path, settings);
}

TAsyncDescribeExternalDataSourceResult TSession::DescribeExternalDataSource(const std::string& path, const TDescribeExternalDataSourceSettings& settings) {
    return Client_->DescribeExternalDataSource(*this, path, settings);
}

TAsyncDescribeExternalTableResult TSession::DescribeExternalTable(const std::string& path, const TDescribeExternalTableSettings& settings) {
    return Client_->DescribeExternalTable(*this, path, settings);
}

TAsyncDescribeSystemViewResult TSession::DescribeSystemView(const std::string& path,
        const TDescribeSystemViewSettings& settings)
{
    return Client_->DescribeSystemView(*this, path, settings);
}

TAsyncDataQueryResult TSession::ExecuteDataQuery(const std::string& query, const TTxControl& txControl,
    const TExecDataQuerySettings& settings)
{
    return Client_->ExecuteDataQuery(*this, query, txControl, nullptr, settings);
}

TAsyncDataQueryResult TSession::ExecuteDataQuery(const std::string& query, const TTxControl& txControl,
    TParams&& params, const TExecDataQuerySettings& settings)
{
    auto paramsPtr = params.Empty() ? nullptr : params.GetProtoMapPtr();
    return Client_->ExecuteDataQuery(*this, query, txControl, paramsPtr, settings);
}

TAsyncDataQueryResult TSession::ExecuteDataQuery(const std::string& query, const TTxControl& txControl,
    const TParams& params, const TExecDataQuerySettings& settings)
{
    if (params.Empty()) {
        return Client_->ExecuteDataQuery(
            *this,
            query,
            txControl,
            nullptr,
            settings);
    } else {
        using TProtoParamsType = const ::google::protobuf::Map<TStringType, Ydb::TypedValue>;
        return Client_->ExecuteDataQuery<TProtoParamsType&>(
            *this,
            query,
            txControl,
            params.GetProtoMap(),
            settings);
    }
}

TAsyncPrepareQueryResult TSession::PrepareDataQuery(const std::string& query, const TPrepareDataQuerySettings& settings) {
    auto maybeQuery = SessionImpl_->GetQueryFromCache(query, Client_->Settings_.AllowRequestMigration_);
    if (maybeQuery) {
        TStatus status(EStatus::SUCCESS, NYdb::NIssue::TIssues());
        TDataQuery dataQuery(*this, query, maybeQuery->QueryId, maybeQuery->ParameterTypes);
        TPrepareQueryResult result(std::move(status), dataQuery, true);
        return MakeFuture(result);
    }

    Client_->CacheMissCounter.Inc();

    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->PrepareDataQuery(*this, query, settings),
        true,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncStatus TSession::ExecuteSchemeQuery(const std::string& query, const TExecSchemeQuerySettings& settings) {
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->ExecuteSchemeQuery(*this, query, settings),
        true,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncBeginTransactionResult TSession::BeginTransaction(const TTxSettings& txSettings,
    const TBeginTxSettings& settings)
{
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->BeginTransaction(*this, txSettings, settings),
        true,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncExplainDataQueryResult TSession::ExplainDataQuery(const std::string& query,
    const TExplainDataQuerySettings& settings)
{
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->ExplainDataQuery(*this, query, settings),
        true,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TAsyncTablePartIterator TSession::ReadTable(const std::string& path,
    const TReadTableSettings& settings)
{
    auto promise = NThreading::NewPromise<TTablePartIterator>();
    auto readTableIteratorBuilder = [promise](NThreading::TFuture<std::pair<TPlainStatus, TTableClient::TImpl::TReadTableStreamProcessorPtr>> future) mutable {
        Y_ASSERT(future.HasValue());
        auto pair = future.ExtractValue();
            promise.SetValue(TTablePartIterator(
                pair.second ? std::make_shared<TTablePartIterator::TReaderImpl>(
                pair.second, pair.first.Endpoint) : nullptr, std::move(pair.first))
            );
    };
    Client_->ReadTable(*this, path, settings).Subscribe(readTableIteratorBuilder);
    return InjectSessionStatusInterception(
        SessionImpl_,
        promise.GetFuture(),
        false,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

void TSession::InvalidateQueryCache() {
    SessionImpl_->InvalidateQueryCache();
}

TAsyncStatus TSession::Close(const TCloseSessionSettings& settings) {
    return Client_->Close(SessionImpl_.get(), settings);
}

TAsyncKeepAliveResult TSession::KeepAlive(const TKeepAliveSettings &settings) {
    return InjectSessionStatusInterception(
        SessionImpl_,
        Client_->KeepAlive(SessionImpl_.get(), settings),
        true,
        GetMinTimeToTouch(Client_->Settings_.SessionPoolSettings_));
}

TTableBuilder TSession::GetTableBuilder() {
    return TTableBuilder();
}

TParamsBuilder TSession::GetParamsBuilder() {
    return TParamsBuilder();
}

TTypeBuilder TSession::GetTypeBuilder() {
    return TTypeBuilder();
}

const std::string& TSession::GetId() const {
    return SessionImpl_->GetId();
}

const std::optional<TDeadline>& TSession::GetPropagatedDeadline() const {
    return SessionImpl_->PropagatedDeadline_;
}

void TSession::SetPropagatedDeadline(const TDeadline& deadline) {
    SessionImpl_->PropagatedDeadline_ = deadline;
}

////////////////////////////////////////////////////////////////////////////////

TTxControl::TTxControl(const TTransaction& tx)
    : Tx_(tx)
{}

TTxControl::TTxControl(const TTxSettings& begin)
    : BeginTx_(begin)
{}

////////////////////////////////////////////////////////////////////////////////

TTransaction::TTransaction(const TSession& session, const std::string& txId)
    : TransactionImpl_(std::make_shared<TTransaction::TImpl>(session, txId))
{
    SessionId_ = &TransactionImpl_->Session_.GetId();
    TxId_ = &TransactionImpl_->TxId_;
}

bool TTransaction::IsActive() const
{
    return TransactionImpl_->IsActive();
}

TAsyncStatus TTransaction::Precommit() const
{
    return TransactionImpl_->Precommit();
}

NThreading::TFuture<void> TTransaction::ProcessFailure() const
{
    return TransactionImpl_->ProcessFailure();
}

TAsyncCommitTransactionResult TTransaction::Commit(const TCommitTxSettings& settings)
{
    return TransactionImpl_->Commit(settings);
}

TAsyncStatus TTransaction::Rollback(const TRollbackTxSettings& settings)
{
    return TransactionImpl_->Rollback(settings);
}

TSession TTransaction::GetSession() const
{
    return TransactionImpl_->GetSession();
}

void TTransaction::AddPrecommitCallback(TPrecommitTransactionCallback cb)
{
    TransactionImpl_->AddPrecommitCallback(std::move(cb));
}

void TTransaction::AddOnFailureCallback(TOnFailureTransactionCallback cb) {
    TransactionImpl_->AddOnFailureCallback(std::move(cb));
}

////////////////////////////////////////////////////////////////////////////////

TDataQuery::TDataQuery(const TSession& session, const std::string& text, const std::string& id)
    : Impl_(new TImpl(session, text, session.Client_->Settings_.KeepDataQueryText_, id,
                      session.Client_->Settings_.AllowRequestMigration_))
{}

TDataQuery::TDataQuery(const TSession& session, const std::string& text, const std::string& id,
    const ::google::protobuf::Map<TStringType, Ydb::Type>& types)
    : Impl_(new TImpl(session, text, session.Client_->Settings_.KeepDataQueryText_, id,
                      session.Client_->Settings_.AllowRequestMigration_, types))
{}

const std::string& TDataQuery::GetId() const {
    return Impl_->GetId();
}

const std::optional<std::string>& TDataQuery::GetText() const {
    return Impl_->GetText();
}

std::map<std::string, TType> TDataQuery::GetParameterTypes() const {
    std::map<std::string, TType> typesMap;
    for (const auto& param : Impl_->ParameterTypes_) {
        typesMap.emplace(param.first, TType(param.second));
    }
    return typesMap;
}

TParamsBuilder TDataQuery::GetParamsBuilder() const {
    return TParamsBuilder(Impl_->ParameterTypes_);
}

TAsyncDataQueryResult TDataQuery::Execute(const TTxControl& txControl,
    const TExecDataQuerySettings& settings)
{
    return Impl_->Session_.Client_->ExecuteDataQuery(Impl_->Session_, *this, txControl, nullptr, settings, false);
}

TAsyncDataQueryResult TDataQuery::Execute(const TTxControl& txControl, TParams&& params,
    const TExecDataQuerySettings& settings)
{
    auto paramsPtr = params.Empty() ? nullptr : params.GetProtoMapPtr();
    return Impl_->Session_.Client_->ExecuteDataQuery(
        Impl_->Session_,
        *this,
        txControl,
        paramsPtr,
        settings,
        false);
}

TAsyncDataQueryResult TDataQuery::Execute(const TTxControl& txControl, const TParams& params,
    const TExecDataQuerySettings& settings)
{
    if (params.Empty()) {
        return Impl_->Session_.Client_->ExecuteDataQuery(
            Impl_->Session_,
            *this,
            txControl,
            nullptr,
            settings,
            false);
    } else {
        using TProtoParamsType = const ::google::protobuf::Map<TStringType, Ydb::TypedValue>;
        return Impl_->Session_.Client_->ExecuteDataQuery<TProtoParamsType&>(
            Impl_->Session_,
            *this,
            txControl,
            params.GetProtoMap(),
            settings,
            false);
    }
}

////////////////////////////////////////////////////////////////////////////////

TCreateSessionResult::TCreateSessionResult(TStatus&& status, TSession&& session)
    : TStatus(std::move(status))
    , Session_(std::move(session))
{}

TSession TCreateSessionResult::GetSession() const {
    CheckStatusOk("TCreateSessionResult::GetSession");
    return Session_;
}

////////////////////////////////////////////////////////////////////////////////

TKeepAliveResult::TKeepAliveResult(TStatus&& status, ESessionStatus sessionStatus)
    : TStatus(std::move(status))
    , SessionStatus(sessionStatus)
{}

ESessionStatus TKeepAliveResult::GetSessionStatus() const {
    return SessionStatus;
}

////////////////////////////////////////////////////////////////////////////////

TPrepareQueryResult::TPrepareQueryResult(TStatus&& status, const TDataQuery& query, bool fromCache)
    : TStatus(std::move(status))
    , PreparedQuery_(query)
    , FromCache_(fromCache)
{}

TDataQuery TPrepareQueryResult::GetQuery() const {
    CheckStatusOk("TPrepareQueryResult");
    return PreparedQuery_;
}

bool TPrepareQueryResult::IsQueryFromCache() const {
    CheckStatusOk("TPrepareQueryResult");
    return FromCache_;
}

////////////////////////////////////////////////////////////////////////////////

TExplainQueryResult::TExplainQueryResult(TStatus&& status, std::string&& plan, std::string&& ast, std::string&& diagnostics)
    : TStatus(std::move(status))
    , Plan_(std::move(plan))
    , Ast_(std::move(ast))
    , Diagnostics_(std::move(diagnostics))
{}

const std::string& TExplainQueryResult::GetPlan() const {
    CheckStatusOk("TExplainQueryResult::GetPlan");
    return Plan_;
}

const std::string& TExplainQueryResult::GetAst() const {
    CheckStatusOk("TExplainQueryResult::GetAst");
    return Ast_;
}

const std::string& TExplainQueryResult::GetDiagnostics() const {
    CheckStatusOk("TExplainQueryResult::GetDiagnostics");
    return Diagnostics_;
}

////////////////////////////////////////////////////////////////////////////////

TDescribeTableResult::TDescribeTableResult(TStatus&& status, Ydb::Table::DescribeTableResult&& desc,
    const TDescribeTableSettings& describeSettings)
    : NScheme::TDescribePathResult(std::move(status), desc.self())
    , TableDescription_(std::move(desc), describeSettings)
{}

TTableDescription TDescribeTableResult::GetTableDescription() const {
    CheckStatusOk("TDescribeTableResult::GetTableDescription");
    return TableDescription_;
}

////////////////////////////////////////////////////////////////////////////////

TDataQueryResult::TDataQueryResult(TStatus&& status, std::vector<TResultSet>&& resultSets,
    const std::optional<TTransaction>& transaction, const std::optional<TDataQuery>& dataQuery, bool fromCache, const std::optional<TQueryStats> &queryStats)
    : TStatus(std::move(status))
    , Transaction_(transaction)
    , ResultSets_(std::move(resultSets))
    , DataQuery_(dataQuery)
    , FromCache_(fromCache)
    , QueryStats_(queryStats)
{}

const std::vector<TResultSet>& TDataQueryResult::GetResultSets() const {
    return ResultSets_;
}

std::vector<TResultSet> TDataQueryResult::ExtractResultSets() && {
    return std::move(ResultSets_);
}

TResultSet TDataQueryResult::GetResultSet(size_t resultIndex) const {
    if (resultIndex >= ResultSets_.size()) {
        RaiseError(std::string("Requested index out of range\n"));
    }

    return ResultSets_[resultIndex];
}

TResultSetParser TDataQueryResult::GetResultSetParser(size_t resultIndex) const {
    return TResultSetParser(GetResultSet(resultIndex));
}

std::optional<TTransaction> TDataQueryResult::GetTransaction() const {
    return Transaction_;
}

std::optional<TDataQuery> TDataQueryResult::GetQuery() const {
    return DataQuery_;
}

bool TDataQueryResult::IsQueryFromCache() const {
    return FromCache_;
}

const std::optional<TQueryStats>& TDataQueryResult::GetStats() const {
    return QueryStats_;
}

const std::string TDataQueryResult::GetQueryPlan() const {
    if (QueryStats_.has_value()) {
        return NYdb::TProtoAccessor::GetProto(*QueryStats_).query_plan();
    } else {
        return "";
    }
}

////////////////////////////////////////////////////////////////////////////////

TBeginTransactionResult::TBeginTransactionResult(TStatus&& status, TTransaction transaction)
    : TStatus(std::move(status))
    , Transaction_(transaction)
{}

const TTransaction& TBeginTransactionResult::GetTransaction() const {
    CheckStatusOk("TDataQueryResult::GetTransaction");
    return Transaction_;
}

////////////////////////////////////////////////////////////////////////////////

TCommitTransactionResult::TCommitTransactionResult(TStatus&& status, const std::optional<TQueryStats>& queryStats)
    : TStatus(std::move(status))
    , QueryStats_(queryStats)
{}

const std::optional<TQueryStats>& TCommitTransactionResult::GetStats() const {
    return QueryStats_;
}

////////////////////////////////////////////////////////////////////////////////

TCopyItem::TCopyItem(const std::string& source, const std::string& destination)
    : Source_(source)
    , Destination_(destination)
    , OmitIndexes_(false) {
}

const std::string& TCopyItem::SourcePath() const {
    return Source_;
}

const std::string& TCopyItem::DestinationPath() const {
    return Destination_;
}

TCopyItem& TCopyItem::SetOmitIndexes() {
    OmitIndexes_ = true;
    return *this;
}

bool TCopyItem::OmitIndexes() const {
    return OmitIndexes_;
}

void TCopyItem::Out(IOutputStream& o) const {
    o << "{ src: \"" << Source_ << "\""
      << ", dst: \"" << Destination_ << "\""
      << " }";
}

////////////////////////////////////////////////////////////////////////////////

TRenameItem::TRenameItem(const std::string& source, const std::string& destination)
    : Source_(source)
    , Destination_(destination)
    , ReplaceDestination_(false) {
}

const std::string& TRenameItem::SourcePath() const {
    return Source_;
}

const std::string& TRenameItem::DestinationPath() const {
    return Destination_;
}

TRenameItem& TRenameItem::SetReplaceDestination() {
    ReplaceDestination_ = true;
    return *this;
}

bool TRenameItem::ReplaceDestination() const {
    return ReplaceDestination_;
}

////////////////////////////////////////////////////////////////////////////////

TIndexDescription::TIndexDescription(
    const std::string& name,
    EIndexType type,
    const std::vector<std::string>& indexColumns,
    const std::vector<std::string>& dataColumns,
    const std::vector<TGlobalIndexSettings>& globalIndexSettings,
    const std::variant<std::monostate, TKMeansTreeSettings, TFulltextIndexSettings, TLocalBloomFilterSettings, TLocalBloomNgramFilterSettings>& specializedIndexSettings
)   : IndexName_(name)
    , IndexType_(type)
    , IndexColumns_(indexColumns)
    , DataColumns_(dataColumns)
    , GlobalIndexSettings_(globalIndexSettings)
    , SpecializedIndexSettings_(specializedIndexSettings)
{}

TIndexDescription::TIndexDescription(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const std::vector<std::string>& dataColumns,
    const std::vector<TGlobalIndexSettings>& globalIndexSettings
)   : TIndexDescription(name, EIndexType::GlobalSync, indexColumns, dataColumns, globalIndexSettings)
{}

TIndexDescription::TIndexDescription(const Ydb::Table::TableIndex& tableIndex)
    : TIndexDescription(FromProto(tableIndex))
{}

TIndexDescription::TIndexDescription(const Ydb::Table::TableIndexDescription& tableIndexDesc)
    : TIndexDescription(FromProto(tableIndexDesc))
{}

const std::string& TIndexDescription::GetIndexName() const {
    return IndexName_;
}

EIndexType TIndexDescription::GetIndexType() const {
    return IndexType_;
}

const std::vector<std::string>& TIndexDescription::GetIndexColumns() const {
    return IndexColumns_;
}

const std::vector<std::string>& TIndexDescription::GetDataColumns() const {
    return DataColumns_;
}

const std::variant<std::monostate, TKMeansTreeSettings, TFulltextIndexSettings, TLocalBloomFilterSettings, TLocalBloomNgramFilterSettings>& TIndexDescription::GetIndexSettings() const {
    return SpecializedIndexSettings_;
}

uint64_t TIndexDescription::GetSizeBytes() const {
    return SizeBytes_;
}

void TIndexDescription::SetParallel(uint32_t parallel) {
    Parallel_ = parallel;
}

TIndexDescription TIndexDescription::CreateGlobalIndex(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const std::vector<std::string>& dataColumns,
    const TGlobalIndexSettings& indexTableSettings
) {
    return TIndexDescription(name, EIndexType::GlobalSync, indexColumns, dataColumns, {indexTableSettings});
}

TIndexDescription TIndexDescription::CreateGlobalAsyncIndex(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const std::vector<std::string>& dataColumns,
    const TGlobalIndexSettings& indexTableSettings
) {
    return TIndexDescription(name, EIndexType::GlobalAsync, indexColumns, dataColumns, {indexTableSettings});
}

TIndexDescription TIndexDescription::CreateGlobalUniqueIndex(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const std::vector<std::string>& dataColumns,
    const TGlobalIndexSettings& indexTableSettings
) {
    return TIndexDescription(name, EIndexType::GlobalUnique, indexColumns, dataColumns, {indexTableSettings});
}

TIndexDescription TIndexDescription::CreateVectorIndex(
    const std::string& name,
    const std::string& vectorColumn,
    const TKMeansTreeSettings& specializedIndexSettings,
    const std::vector<std::string>& dataColumns,
    const TGlobalIndexSettings& levelTableSettings,
    const TGlobalIndexSettings& postingTableSettings
) {
    return TIndexDescription(
        name, EIndexType::GlobalVectorKMeansTree, {vectorColumn}, dataColumns,
        {levelTableSettings, postingTableSettings}, specializedIndexSettings
    );
}

TIndexDescription TIndexDescription::CreatePrefixedVectorIndex(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const TKMeansTreeSettings& specializedIndexSettings,
    const std::vector<std::string>& dataColumns,
    const TGlobalIndexSettings& levelTableSettings,
    const TGlobalIndexSettings& postingTableSettings,
    const TGlobalIndexSettings& prefixTableSettings
) {
    return TIndexDescription(
        name, EIndexType::GlobalVectorKMeansTree, indexColumns, dataColumns,
        {levelTableSettings, postingTableSettings, prefixTableSettings}, specializedIndexSettings
    );
}

TIndexDescription TIndexDescription::CreateHnswIndex(
    const std::string& name,
    const std::string& vectorColumn,
    const THnswIndexSettings& settings
) {
    return TIndexDescription(
        name, EIndexType::GlobalHnsw, {vectorColumn}, settings.DataColumns,
        {settings.LevelTableSettings, settings.PostingTableSettings}, settings.VectorSettings
    );
}

TIndexDescription TIndexDescription::CreatePrefixedHnswIndex(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const THnswIndexSettings& settings
) {
    return TIndexDescription(
        name, EIndexType::GlobalHnsw, indexColumns, settings.DataColumns,
        {settings.LevelTableSettings, settings.PostingTableSettings, settings.PrefixTableSettings}, settings.VectorSettings
    );
}

TIndexDescription TIndexDescription::CreateFulltextPlainIndex(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const TFulltextIndexSettings& specializedIndexSettings,
    const std::vector<std::string>& dataColumns,
    const TGlobalIndexSettings& indexTableSettings
) {
    return TIndexDescription(
        name, EIndexType::GlobalFulltextPlain, indexColumns, dataColumns,
        {indexTableSettings}, specializedIndexSettings
    );
}

TIndexDescription TIndexDescription::CreateFulltextRelevanceIndex(
    const std::string& name,
    const std::vector<std::string>& indexColumns,
    const TFulltextIndexSettings& specializedIndexSettings,
    const std::vector<std::string>& dataColumns,
    const TGlobalIndexSettings& postingTableSettings,
    const TGlobalIndexSettings& dictTableSettings,
    const TGlobalIndexSettings& docsTableSettings,
    const TGlobalIndexSettings& statsTableSettings
) {
    return TIndexDescription(
        name, EIndexType::GlobalFulltextRelevance, indexColumns, dataColumns,
        {dictTableSettings, docsTableSettings, statsTableSettings, postingTableSettings}, specializedIndexSettings
    );
}

std::optional<TReadReplicasSettings> TReadReplicasSettings::FromProto(const Ydb::Table::ReadReplicasSettings& proto) {
    switch (proto.settings_case()) {
    case Ydb::Table::ReadReplicasSettings::kPerAzReadReplicasCount:
        return TReadReplicasSettings(
            TReadReplicasSettings::EMode::PerAz,
            proto.per_az_read_replicas_count());
    case Ydb::Table::ReadReplicasSettings::kAnyAzReadReplicasCount:
        return TReadReplicasSettings(
            TReadReplicasSettings::EMode::AnyAz,
            proto.any_az_read_replicas_count());
    default:
        return { };
    }
}

void TReadReplicasSettings::SerializeTo(Ydb::Table::ReadReplicasSettings& proto) const {
    switch (GetMode()) {
    case TReadReplicasSettings::EMode::PerAz:
        proto.set_per_az_read_replicas_count(GetReadReplicasCount());
        break;
    case TReadReplicasSettings::EMode::AnyAz:
        proto.set_any_az_read_replicas_count(GetReadReplicasCount());
        break;
    default:
        break;
    }
}

std::optional<TMetricsSettings> TMetricsSettings::FromProto(
    const Ydb::Table::MetricsSettings& proto
) {
    switch (proto.metrics_level()) {
    case Ydb::Table::MetricsSettings::METRICS_LEVEL_UNSPECIFIED:
        return TMetricsSettings(TMetricsSettings::EMetricsLevel::Unspecified);

    case Ydb::Table::MetricsSettings::METRICS_LEVEL_DISABLED:
        return TMetricsSettings(TMetricsSettings::EMetricsLevel::Disabled);

    case Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE:
        return TMetricsSettings(TMetricsSettings::EMetricsLevel::Database);

    case Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE:
        return TMetricsSettings(TMetricsSettings::EMetricsLevel::Table);

    case Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION:
        return TMetricsSettings(TMetricsSettings::EMetricsLevel::Partition);

    default:
        return TMetricsSettings(TMetricsSettings::EMetricsLevel::Unspecified);
    }
}

/**
 * Read the metrics configuration to the corresponding protobuf message.
 *
 * @param[in,out] proto The message to write to
 */
void TMetricsSettings::SerializeTo(Ydb::Table::MetricsSettings& proto) const {
    switch (GetMetricsLevel()) {
    case EMetricsLevel::Unspecified:
        proto.set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_UNSPECIFIED);
        break;

    case EMetricsLevel::Disabled:
        proto.set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_DISABLED);
        break;

    case EMetricsLevel::Database:
        proto.set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE);
        break;

    case EMetricsLevel::Table:
        proto.set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE);
        break;

    case EMetricsLevel::Partition:
        proto.set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION);
        break;
    }
}


TGlobalIndexSettings TGlobalIndexSettings::FromProto(const Ydb::Table::GlobalIndexSettings& proto) {
    auto partitionsFromProto = [](const Ydb::Table::GlobalIndexSettings& proto) -> TUniformOrExplicitPartitions {
        switch (proto.partitions_case()) {
        case Ydb::Table::GlobalIndexSettings::kUniformPartitions:
            return proto.uniform_partitions();
        case Ydb::Table::GlobalIndexSettings::kPartitionAtKeys:
            return TExplicitPartitions::FromProto(proto.partition_at_keys());
        default:
            return {};
        }
    };

    std::optional<TMetricsSettings> metricsSettings;

    if (proto.has_metrics_settings()) {
        metricsSettings = TMetricsSettings::FromProto(proto.metrics_settings());
    }

    return {
        .PartitioningSettings = TPartitioningSettings(proto.partitioning_settings()),
        .Partitions = partitionsFromProto(proto),
        .ReadReplicasSettings = TReadReplicasSettings::FromProto(proto.read_replicas_settings()),
        .MetricsSettings = metricsSettings,
    };
}

void TGlobalIndexSettings::SerializeTo(Ydb::Table::GlobalIndexSettings& settings) const {
    *settings.mutable_partitioning_settings() = PartitioningSettings.GetProto();

    auto variantVisitor = [&settings](auto&& partitions) {
        using T = std::decay_t<decltype(partitions)>;
        if constexpr (std::is_same_v<T, uint64_t>) {
            settings.set_uniform_partitions(partitions);
        } else if constexpr (std::is_same_v<T, TExplicitPartitions>) {
            partitions.SerializeTo(*settings.mutable_partition_at_keys());
        }
    };
    std::visit(std::move(variantVisitor), Partitions);

    if (ReadReplicasSettings) {
        ReadReplicasSettings->SerializeTo(*settings.mutable_read_replicas_settings());
    }

    if (MetricsSettings) {
        MetricsSettings->SerializeTo(*settings.mutable_metrics_settings());
    }
}

TVectorIndexSettings TVectorIndexSettings::FromProto(const Ydb::Table::VectorIndexSettings& proto) {
    auto covertMetric = [&] {
        switch (proto.metric()) {
        case Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT:
            return EMetric::InnerProduct;
        case Ydb::Table::VectorIndexSettings::SIMILARITY_COSINE:
            return EMetric::CosineSimilarity;
        case Ydb::Table::VectorIndexSettings::DISTANCE_COSINE:
            return EMetric::CosineDistance;
        case Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN:
            return EMetric::Manhattan;
        case Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN:
            return EMetric::Euclidean;
        default:
            return EMetric::Unspecified;
        }
    };

    auto convertVectorType = [&] {
        switch (proto.vector_type()) {
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT:
            return EVectorType::Float;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT16:
            return EVectorType::Float16;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BFLOAT16:
            return EVectorType::BFloat16;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E4M3:
            return EVectorType::Float8E4M3;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E5M2:
            return EVectorType::Float8E5M2;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT4:
            return EVectorType::Uint4;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT4:
            return EVectorType::Int4;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8:
            return EVectorType::Uint8;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT8:
            return EVectorType::Int8;
        case Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT:
            return EVectorType::Bit;
        default:
            return EVectorType::Unspecified;
        }
    };

    return {
        .Metric = covertMetric(),
        .VectorType = convertVectorType(),
        .VectorDimension = proto.vector_dimension(),
        .MinRows = proto.has_min_rows() ? proto.min_rows() : DefaultMinRows,
        .M = proto.has_m() ? proto.m() : DefaultM,
        .EfConstruction = proto.has_ef_construction() ? proto.ef_construction() : DefaultEfConstruction,
        .DeltaRows = proto.has_delta_rows() ? proto.delta_rows() : DefaultDeltaRows,
    };
}

void TVectorIndexSettings::SerializeTo(Ydb::Table::VectorIndexSettings& settings) const {
    auto convertMetric = [&] {
        switch (Metric) {
        case EMetric::InnerProduct:
            return Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT;
        case EMetric::CosineSimilarity:
            return Ydb::Table::VectorIndexSettings::SIMILARITY_COSINE;
        case EMetric::CosineDistance:
            return Ydb::Table::VectorIndexSettings::DISTANCE_COSINE;
        case EMetric::Manhattan:
            return Ydb::Table::VectorIndexSettings::DISTANCE_MANHATTAN;
        case EMetric::Euclidean:
            return Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN;
        case EMetric::Unspecified:
            return Ydb::Table::VectorIndexSettings::METRIC_UNSPECIFIED;
        }
    };

    auto convertVectorType = [&] {
        switch (VectorType) {
        case EVectorType::Float:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT;
        case EVectorType::Float16:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT16;
        case EVectorType::BFloat16:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BFLOAT16;
        case EVectorType::Float8E4M3:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E4M3;
        case EVectorType::Float8E5M2:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E5M2;
        case EVectorType::Uint4:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT4;
        case EVectorType::Int4:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT4;
        case EVectorType::Uint8:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT8;
        case EVectorType::Int8:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT8;
        case EVectorType::Bit:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_BIT;
        case EVectorType::Unspecified:
            return Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UNSPECIFIED;
        }
    };

    settings.set_metric(convertMetric());
    settings.set_vector_type(convertVectorType());
    settings.set_vector_dimension(VectorDimension);
    if (MinRows != DefaultMinRows) {
        settings.set_min_rows(MinRows);
    } else {
        settings.clear_min_rows();
    }
    if (M != DefaultM) {
        settings.set_m(M);
    } else {
        settings.clear_m();
    }
    if (EfConstruction != DefaultEfConstruction) {
        settings.set_ef_construction(EfConstruction);
    } else {
        settings.clear_ef_construction();
    }
    if (DeltaRows != DefaultDeltaRows) {
        settings.set_delta_rows(DeltaRows);
    } else {
        settings.clear_delta_rows();
    }
}

void TVectorIndexSettings::Out(IOutputStream& o) const {
    o << *this;
}

TLocalBloomFilterSettings TLocalBloomFilterSettings::FromProto(const Ydb::Table::LocalBloomFilterIndex& proto) {
    TLocalBloomFilterSettings settings;
    if (proto.has_false_positive_probability()) {
        settings.FalsePositiveProbability = proto.false_positive_probability();
    }
    return settings;
}

void TLocalBloomFilterSettings::SerializeTo(Ydb::Table::LocalBloomFilterIndex& proto) const {
    if (FalsePositiveProbability) {
        proto.set_false_positive_probability(*FalsePositiveProbability);
    }
}

TLocalBloomNgramFilterSettings TLocalBloomNgramFilterSettings::FromProto(const Ydb::Table::LocalBloomNgramFilterIndex& proto) {
    TLocalBloomNgramFilterSettings settings;
    if (proto.ngram_size() != 0) {
        settings.NgramSize = proto.ngram_size();
    }
    if (proto.has_case_sensitive()) {
        settings.CaseSensitive = proto.case_sensitive();
    }
    if (proto.has_false_positive_probability()) {
        settings.FalsePositiveProbability = proto.false_positive_probability();
    }
    return settings;
}

void TLocalBloomNgramFilterSettings::SerializeTo(Ydb::Table::LocalBloomNgramFilterIndex& proto) const {
    if (NgramSize) {
        proto.set_ngram_size(*NgramSize);
    }
    if (CaseSensitive) {
        proto.set_case_sensitive(*CaseSensitive);
    }
    if (FalsePositiveProbability) {
        proto.set_false_positive_probability(*FalsePositiveProbability);
    }
}

TKMeansTreeSettings TKMeansTreeSettings::FromProto(const Ydb::Table::KMeansTreeSettings& proto) {
    return {
        .Settings = TVectorIndexSettings::FromProto(proto.settings()),
        .Clusters = proto.clusters(),
        .Levels = proto.levels(),
        .OverlapClusters = proto.overlap_clusters(),
        .OverlapRatio = proto.overlap_ratio(),
        .AutoUpdate = proto.has_autoupdate() ? std::make_optional(proto.autoupdate()) : std::nullopt,
    };
}

void TKMeansTreeSettings::SerializeTo(Ydb::Table::KMeansTreeSettings& settings) const {
    Settings.SerializeTo(*settings.mutable_settings());
    settings.set_clusters(Clusters);
    settings.set_levels(Levels);
    settings.set_overlap_clusters(OverlapClusters);
    settings.set_overlap_ratio(OverlapRatio);
    if (AutoUpdate.has_value()) {
        settings.set_autoupdate(*AutoUpdate);
    } else {
        settings.clear_autoupdate();
    }
}

void TKMeansTreeSettings::Out(IOutputStream& o) const {
    o << *this;
}

TFulltextIndexSettings::TAnalyzers FromProto(const Ydb::Table::FulltextIndexSettings::Analyzers& proto) {
    using ETokenizer = TFulltextIndexSettings::ETokenizer;
    using TAnalyzers = TFulltextIndexSettings::TAnalyzers;

    auto convertTokenizer = [&] {
        switch (proto.tokenizer()) {
        case Ydb::Table::FulltextIndexSettings::WHITESPACE:
            return ETokenizer::Whitespace;
        case Ydb::Table::FulltextIndexSettings::STANDARD:
            return ETokenizer::Standard;
        case Ydb::Table::FulltextIndexSettings::KEYWORD:
            return ETokenizer::Keyword;
        case Ydb::Table::FulltextIndexSettings::ALPHANUMERIC:
            return ETokenizer::Alphanumeric;
        default:
            return ETokenizer::Unspecified;
        }
    };

    TAnalyzers result;
    result.Tokenizer = convertTokenizer();

    if (proto.has_language()) {
        result.Language = proto.language();
    }
    if (proto.has_use_filter_lowercase()) {
        result.UseFilterLowercase = proto.use_filter_lowercase();
    }
    if (proto.has_use_filter_stopwords()) {
        result.UseFilterStopwords = proto.use_filter_stopwords();
    }
    if (proto.has_use_filter_ngram()) {
        result.UseFilterNgram = proto.use_filter_ngram();
    }
    if (proto.has_use_filter_edge_ngram()) {
        result.UseFilterEdgeNgram = proto.use_filter_edge_ngram();
    }
    if (proto.has_filter_ngram_min_length()) {
        result.FilterNgramMinLength = proto.filter_ngram_min_length();
    }
    if (proto.has_filter_ngram_max_length()) {
        result.FilterNgramMaxLength = proto.filter_ngram_max_length();
    }
    if (proto.has_use_filter_length()) {
        result.UseFilterLength = proto.use_filter_length();
    }
    if (proto.has_filter_length_min()) {
        result.FilterLengthMin = proto.filter_length_min();
    }
    if (proto.has_filter_length_max()) {
        result.FilterLengthMax = proto.filter_length_max();
    }
    if (proto.has_use_filter_snowball()) {
        result.UseFilterSnowball = proto.use_filter_snowball();
    }
    if (proto.has_use_filter_superlemmer()) {
        result.UseFilterSuperLemmer = proto.use_filter_superlemmer();
    }

    return result;
}

Ydb::Table::FulltextIndexSettings::Analyzers ToProto(const TFulltextIndexSettings::TAnalyzers& analyzers) {
    using ETokenizer = TFulltextIndexSettings::ETokenizer;

    auto convertTokenizer = [&] {
        switch (*analyzers.Tokenizer) {
        case ETokenizer::Whitespace:
            return Ydb::Table::FulltextIndexSettings::WHITESPACE;
        case ETokenizer::Standard:
            return Ydb::Table::FulltextIndexSettings::STANDARD;
        case ETokenizer::Keyword:
            return Ydb::Table::FulltextIndexSettings::KEYWORD;
        case ETokenizer::Alphanumeric:
            return Ydb::Table::FulltextIndexSettings::ALPHANUMERIC;
        case ETokenizer::Unspecified:
            return Ydb::Table::FulltextIndexSettings::TOKENIZER_UNSPECIFIED;
        }
        return Ydb::Table::FulltextIndexSettings::TOKENIZER_UNSPECIFIED;
    };

    Ydb::Table::FulltextIndexSettings::Analyzers proto;
    if (analyzers.Tokenizer) {
        proto.set_tokenizer(convertTokenizer());
    }
    if (analyzers.Language.has_value()) {
        proto.set_language(*analyzers.Language);
    }
    if (analyzers.UseFilterLowercase.has_value()) {
        proto.set_use_filter_lowercase(*analyzers.UseFilterLowercase);
    }
    if (analyzers.UseFilterStopwords.has_value()) {
        proto.set_use_filter_stopwords(*analyzers.UseFilterStopwords);
    }
    if (analyzers.UseFilterNgram.has_value()) {
        proto.set_use_filter_ngram(*analyzers.UseFilterNgram);
    }
    if (analyzers.UseFilterEdgeNgram.has_value()) {
        proto.set_use_filter_edge_ngram(*analyzers.UseFilterEdgeNgram);
    }
    if (analyzers.FilterNgramMinLength.has_value()) {
        proto.set_filter_ngram_min_length(*analyzers.FilterNgramMinLength);
    }
    if (analyzers.FilterNgramMaxLength.has_value()) {
        proto.set_filter_ngram_max_length(*analyzers.FilterNgramMaxLength);
    }
    if (analyzers.UseFilterLength.has_value()) {
        proto.set_use_filter_length(*analyzers.UseFilterLength);
    }
    if (analyzers.FilterLengthMin.has_value()) {
        proto.set_filter_length_min(*analyzers.FilterLengthMin);
    }
    if (analyzers.FilterLengthMax.has_value()) {
        proto.set_filter_length_max(*analyzers.FilterLengthMax);
    }
    if (analyzers.UseFilterSnowball.has_value()) {
        proto.set_use_filter_snowball(*analyzers.UseFilterSnowball);
    }
    if (analyzers.UseFilterSuperLemmer.has_value()) {
        proto.set_use_filter_superlemmer(*analyzers.UseFilterSuperLemmer);
    }

    return proto;
}

TFulltextIndexSettings::TAnalyzers TFulltextIndexSettings::TAnalyzers::Standard() {
    TAnalyzers result;
    result.Tokenizer = ETokenizer::Standard;
    result.UseFilterLowercase = true;
    result.UseFilterStopwords = true;
    return result;
}

TFulltextIndexSettings::TAnalyzers TFulltextIndexSettings::TAnalyzers::Snowball(std::string language) {
    TAnalyzers result = Standard();
    result.Language = std::move(language);
    result.UseFilterSnowball = true;
    return result;
}

TFulltextIndexSettings::TAnalyzers TFulltextIndexSettings::TAnalyzers::SuperLemmer(std::string language) {
    TAnalyzers result = Standard();
    result.Language = std::move(language);
    result.UseFilterSuperLemmer = true;
    return result;
}

TFulltextIndexSettings::TAnalyzers TFulltextIndexSettings::TAnalyzers::Keyword() {
    TAnalyzers result;
    result.Tokenizer = ETokenizer::Keyword;
    return result;
}

TFulltextIndexSettings::TColumnAnalyzers FromProto(const Ydb::Table::FulltextIndexSettings::ColumnAnalyzers& proto) {
    TFulltextIndexSettings::TColumnAnalyzers result;
    if (proto.has_column()) {
        result.Column = proto.column();
    }
    if (proto.has_analyzers()) {
        result.Analyzers = FromProto(proto.analyzers());
    }
    return result;
}

Ydb::Table::FulltextIndexSettings::ColumnAnalyzers ToProto(const TFulltextIndexSettings::TColumnAnalyzers& columnAnalyzers) {
    Ydb::Table::FulltextIndexSettings::ColumnAnalyzers proto;
    if (columnAnalyzers.Column.has_value()) {
        proto.set_column(*columnAnalyzers.Column);
    }
    if (columnAnalyzers.Analyzers.has_value()) {
        *proto.mutable_analyzers() = ToProto(*columnAnalyzers.Analyzers);
    }
    return proto;
}

TFulltextIndexSettings TFulltextIndexSettings::FromProto(const Ydb::Table::FulltextIndexSettings& proto) {
    TFulltextIndexSettings result;
    for (const auto& columnProto : proto.columns()) {
        result.Columns.push_back(NTable::FromProto(columnProto));
    }
    return result;
}

void TFulltextIndexSettings::SerializeTo(Ydb::Table::FulltextIndexSettings& settings) const {
    for (const auto& column : Columns) {
        *settings.add_columns() = ToProto(column);
    }
}

void TFulltextIndexSettings::Out(IOutputStream& o) const {
    o << *this;
}

template <typename TProto>
TIndexDescription TIndexDescription::FromProto(const TProto& proto) {
    EIndexType type;
    std::vector<std::string> indexColumns;
    std::vector<std::string> dataColumns;
    std::vector<TGlobalIndexSettings> globalIndexSettings;
    std::variant<std::monostate, TKMeansTreeSettings, TFulltextIndexSettings, TLocalBloomFilterSettings, TLocalBloomNgramFilterSettings> specializedIndexSettings = std::monostate{};

    indexColumns.assign(proto.index_columns().begin(), proto.index_columns().end());
    dataColumns.assign(proto.data_columns().begin(), proto.data_columns().end());

    switch (proto.type_case()) {
    case TProto::kGlobalIndex:
        type = EIndexType::GlobalSync;
        globalIndexSettings.emplace_back(TGlobalIndexSettings::FromProto(proto.global_index().settings()));
        break;
    case TProto::kGlobalAsyncIndex:
        type = EIndexType::GlobalAsync;
        globalIndexSettings.emplace_back(TGlobalIndexSettings::FromProto(proto.global_async_index().settings()));
        break;
    case TProto::kGlobalUniqueIndex:
        type = EIndexType::GlobalUnique;
        globalIndexSettings.emplace_back(TGlobalIndexSettings::FromProto(proto.global_unique_index().settings()));
        break;
    case TProto::kGlobalVectorKmeansTreeIndex: {
        type = EIndexType::GlobalVectorKMeansTree;
        const auto &vectorProto = proto.global_vector_kmeans_tree_index();
        const bool prefixVectorIndex = indexColumns.size() > 1;
        globalIndexSettings.resize(prefixVectorIndex ? 3 : 2);
        globalIndexSettings[TGlobalIndexSettings::VectorKMeansTreeLevelTablePosition] =
            TGlobalIndexSettings::FromProto(vectorProto.level_table_settings());
        globalIndexSettings[TGlobalIndexSettings::VectorKMeansTreePostingTablePosition] =
            TGlobalIndexSettings::FromProto(vectorProto.posting_table_settings());
        if (prefixVectorIndex) {
            globalIndexSettings[TGlobalIndexSettings::VectorKMeansTreePrefixTablePosition] =
                TGlobalIndexSettings::FromProto(vectorProto.prefix_table_settings());
        }
        specializedIndexSettings = TKMeansTreeSettings::FromProto(vectorProto.vector_settings());
        break;
    }
    case TProto::kGlobalHnswIndex: {
        type = EIndexType::GlobalHnsw;
        const auto& vectorProto = proto.global_hnsw_index();
        const bool prefixVectorIndex = indexColumns.size() > 1;
        globalIndexSettings.resize(prefixVectorIndex ? 3 : 2);
        globalIndexSettings[TGlobalIndexSettings::VectorKMeansTreeLevelTablePosition] =
            TGlobalIndexSettings::FromProto(vectorProto.level_table_settings());
        globalIndexSettings[TGlobalIndexSettings::VectorKMeansTreePostingTablePosition] =
            TGlobalIndexSettings::FromProto(vectorProto.posting_table_settings());
        if (prefixVectorIndex) {
            globalIndexSettings[TGlobalIndexSettings::VectorKMeansTreePrefixTablePosition] =
                TGlobalIndexSettings::FromProto(vectorProto.prefix_table_settings());
        }
        specializedIndexSettings = TKMeansTreeSettings::FromProto(vectorProto.vector_settings());
        break;
    }
    case TProto::kGlobalFulltextPlainIndex: {
        type = EIndexType::GlobalFulltextPlain;
        const auto& fulltextProto = proto.global_fulltext_plain_index();
        globalIndexSettings.emplace_back(TGlobalIndexSettings::FromProto(fulltextProto.settings()));
        specializedIndexSettings = TFulltextIndexSettings::FromProto(fulltextProto.fulltext_settings());
        break;
    }
    case TProto::kGlobalFulltextRelevanceIndex: {
        type = EIndexType::GlobalFulltextRelevance;
        const auto& fulltextProto = proto.global_fulltext_relevance_index();
        globalIndexSettings.resize(4);
        globalIndexSettings[TGlobalIndexSettings::FulltextRelevanceDictTablePosition] =
            TGlobalIndexSettings::FromProto(fulltextProto.dict_table_settings());
        globalIndexSettings[TGlobalIndexSettings::FulltextRelevanceDocsTablePosition] =
            TGlobalIndexSettings::FromProto(fulltextProto.docs_table_settings());
        globalIndexSettings[TGlobalIndexSettings::FulltextRelevanceStatsTablePosition] =
            TGlobalIndexSettings::FromProto(fulltextProto.stats_table_settings());
        globalIndexSettings[TGlobalIndexSettings::FulltextRelevancePostingTablePosition] =
            TGlobalIndexSettings::FromProto(fulltextProto.posting_table_settings());
        specializedIndexSettings = TFulltextIndexSettings::FromProto(fulltextProto.fulltext_settings());
        break;
    }
    case TProto::kGlobalJsonIndex:
        type = EIndexType::GlobalJson;
        globalIndexSettings.emplace_back(TGlobalIndexSettings::FromProto(proto.global_json_index().settings()));
        break;
    case TProto::kLocalBloomFilterIndex:
        type = EIndexType::LocalBloomFilter;
        specializedIndexSettings = TLocalBloomFilterSettings::FromProto(proto.local_bloom_filter_index());
        break;
    case TProto::kLocalBloomNgramFilterIndex:
        type = EIndexType::LocalBloomNgramFilter;
        specializedIndexSettings = TLocalBloomNgramFilterSettings::FromProto(proto.local_bloom_ngram_filter_index());
        break;
    case TProto::kLocalMinMaxIndex:
        type = EIndexType::LocalMinMax;
        specializedIndexSettings = std::monostate{};
        break;
    case TProto::TYPE_NOT_SET:
        type = EIndexType::GlobalSync;
        globalIndexSettings.resize(1);
        break;
    }

    auto result = TIndexDescription(proto.name(), type, indexColumns, dataColumns, globalIndexSettings, specializedIndexSettings);
    if constexpr (std::is_same_v<TProto, Ydb::Table::TableIndexDescription>) {
        result.SizeBytes_ = proto.size_bytes();
    }
    if constexpr (std::is_same_v<TProto, Ydb::Table::TableIndex>) {
        result.Parallel_ = proto.parallel();
    }

    return result;
}

void TIndexDescription::SerializeTo(Ydb::Table::TableIndex& proto) const {
    proto.set_name(TStringType{IndexName_});
    for (const auto& indexCol : IndexColumns_) {
        proto.add_index_columns(TStringType{indexCol});
    }

    *proto.mutable_data_columns() = {DataColumns_.begin(), DataColumns_.end()};

    proto.set_parallel(Parallel_);

    switch (IndexType_) {
    case EIndexType::GlobalSync: {
        auto& settings = *proto.mutable_global_index()->mutable_settings();
        if (GlobalIndexSettings_.size() == 1)
            GlobalIndexSettings_.at(0).SerializeTo(settings);
        break;
    }
    case EIndexType::GlobalAsync: {
        auto& settings = *proto.mutable_global_async_index()->mutable_settings();
        if (GlobalIndexSettings_.size() == 1)
            GlobalIndexSettings_.at(0).SerializeTo(settings);
        break;
    }
    case EIndexType::GlobalUnique: {
        auto& settings = *proto.mutable_global_unique_index()->mutable_settings();
        if (GlobalIndexSettings_.size() == 1)
            GlobalIndexSettings_.at(0).SerializeTo(settings);
        break;
    }
    case EIndexType::GlobalVectorKMeansTree:
    case EIndexType::GlobalHnsw: {
        auto* global_vector_kmeans_tree_index = IndexType_ == EIndexType::GlobalHnsw
            ? proto.mutable_global_hnsw_index()
            : proto.mutable_global_vector_kmeans_tree_index();
        auto& level_settings = *global_vector_kmeans_tree_index->mutable_level_table_settings();
        auto& posting_settings = *global_vector_kmeans_tree_index->mutable_posting_table_settings();
        auto& vector_settings = *global_vector_kmeans_tree_index->mutable_vector_settings();
        const bool is_prefixed = IndexColumns_.size() > 1;
        if (GlobalIndexSettings_.size() == (is_prefixed ? 3 : 2)) {
            GlobalIndexSettings_.at(TGlobalIndexSettings::VectorKMeansTreeLevelTablePosition).SerializeTo(level_settings);
            GlobalIndexSettings_.at(TGlobalIndexSettings::VectorKMeansTreePostingTablePosition).SerializeTo(posting_settings);
            if (is_prefixed) {
                auto& prefix_settings = *global_vector_kmeans_tree_index->mutable_prefix_table_settings();
                GlobalIndexSettings_.at(TGlobalIndexSettings::VectorKMeansTreePrefixTablePosition).SerializeTo(prefix_settings);
            }
        }
        if (const auto* settings = std::get_if<TKMeansTreeSettings>(&SpecializedIndexSettings_)) {
            settings->SerializeTo(vector_settings);
            if (IndexType_ == EIndexType::GlobalHnsw) {
                // A full HNSW definition must retain explicit defaults when
                // merged over an existing index definition during rebuild.
                auto* vector = vector_settings.mutable_settings();
                vector->set_min_rows(settings->Settings.MinRows);
                vector->set_m(settings->Settings.M);
                vector->set_ef_construction(settings->Settings.EfConstruction);
                vector->set_delta_rows(settings->Settings.DeltaRows);
            }
        }
        if (IndexType_ == EIndexType::GlobalVectorKMeansTree && vector_settings.has_settings()) {
            // Older servers reject unknown vector settings. These parameters
            // apply only to HNSW and must not change existing k-means requests.
            auto* settings = vector_settings.mutable_settings();
            settings->clear_min_rows();
            settings->clear_m();
            settings->clear_ef_construction();
            settings->clear_delta_rows();
        }
        break;
    }
    case EIndexType::GlobalFulltextPlain: {
        auto* global_fulltext_index = proto.mutable_global_fulltext_plain_index();
        auto& settings = *global_fulltext_index->mutable_settings();
        auto& fulltext_settings = *global_fulltext_index->mutable_fulltext_settings();
        if (GlobalIndexSettings_.size() == 1) {
            GlobalIndexSettings_.at(0).SerializeTo(settings);
        }
        if (const auto* ftSettings = std::get_if<TFulltextIndexSettings>(&SpecializedIndexSettings_)) {
            ftSettings->SerializeTo(fulltext_settings);
        }
        break;
    }
    case EIndexType::GlobalFulltextRelevance: {
        auto* global_fulltext_index = proto.mutable_global_fulltext_relevance_index();
        auto& dict_settings = *global_fulltext_index->mutable_dict_table_settings();
        auto& docs_settings = *global_fulltext_index->mutable_docs_table_settings();
        auto& stats_settings = *global_fulltext_index->mutable_stats_table_settings();
        auto& posting_settings = *global_fulltext_index->mutable_posting_table_settings();
        auto& fulltext_settings = *global_fulltext_index->mutable_fulltext_settings();
        if (GlobalIndexSettings_.size() == 4) {
            GlobalIndexSettings_.at(TGlobalIndexSettings::FulltextRelevanceDictTablePosition).SerializeTo(dict_settings);
            GlobalIndexSettings_.at(TGlobalIndexSettings::FulltextRelevanceDocsTablePosition).SerializeTo(docs_settings);
            GlobalIndexSettings_.at(TGlobalIndexSettings::FulltextRelevanceStatsTablePosition).SerializeTo(stats_settings);
            GlobalIndexSettings_.at(TGlobalIndexSettings::FulltextRelevancePostingTablePosition).SerializeTo(posting_settings);
        }
        if (const auto* ftSettings = std::get_if<TFulltextIndexSettings>(&SpecializedIndexSettings_)) {
            ftSettings->SerializeTo(fulltext_settings);
        }
        break;
    }
    case EIndexType::GlobalJson: {
        auto& settings = *proto.mutable_global_json_index()->mutable_settings();
        if (GlobalIndexSettings_.size() == 1) {
            GlobalIndexSettings_.at(0).SerializeTo(settings);
        }
        break;
    }
    case EIndexType::LocalBloomFilter: {
        auto* indexProto = proto.mutable_local_bloom_filter_index();
        if (const auto* settings = std::get_if<TLocalBloomFilterSettings>(&SpecializedIndexSettings_)) {
            settings->SerializeTo(*indexProto);
        }
        break;
    }
    case EIndexType::LocalBloomNgramFilter: {
        auto* indexProto = proto.mutable_local_bloom_ngram_filter_index();
        if (const auto* settings = std::get_if<TLocalBloomNgramFilterSettings>(&SpecializedIndexSettings_)) {
            settings->SerializeTo(*indexProto);
        }
        break;
    }
    case EIndexType::LocalMinMax: {
        proto.mutable_local_min_max_index();
        break;
    }
    case EIndexType::Unknown:
        break;
    }
}

std::string TIndexDescription::ToString() const {
    TString result;
    TStringOutput out(result);
    Out(out);
    return result;
}

void TIndexDescription::Out(IOutputStream& o) const {
    o << "{ name: \"" << IndexName_ << "\"";
    o << ", type: " << IndexType_ << "";
    o << ", index_columns: [" << JoinSeq(", ", IndexColumns_) << "]";

    if (!DataColumns_.empty()) {
        o << ", data_columns: [" << JoinSeq(", ", DataColumns_) << "]";
    }

    switch (IndexType_) {
    case EIndexType::GlobalSync:
    case EIndexType::GlobalAsync:
    case EIndexType::GlobalUnique:
    case EIndexType::GlobalJson:
    case EIndexType::LocalBloomFilter:
    case EIndexType::LocalBloomNgramFilter:
    case EIndexType::LocalMinMax:
    case EIndexType::Unknown:
        break;
    case EIndexType::GlobalVectorKMeansTree:
    case EIndexType::GlobalHnsw:
        if (auto settings = std::get_if<TKMeansTreeSettings>(&SpecializedIndexSettings_)) {
            o << ", vector_settings: " << *settings;
        }
        break;
    case EIndexType::GlobalFulltextPlain:
    case EIndexType::GlobalFulltextRelevance:
        if (auto settings = std::get_if<TFulltextIndexSettings>(&SpecializedIndexSettings_)) {
            o << ", fulltext_settings: " << *settings;
        }
        break;
    }

    o << " }";
}

bool operator==(const TIndexDescription& lhs, const TIndexDescription& rhs) {
    return lhs.GetIndexName() == rhs.GetIndexName()
        && lhs.GetIndexType() == rhs.GetIndexType()
        && lhs.GetIndexColumns() == rhs.GetIndexColumns()
        && lhs.GetDataColumns() == rhs.GetDataColumns();
}

bool operator!=(const TIndexDescription& lhs, const TIndexDescription& rhs) {
    return !(lhs == rhs);
}

////////////////////////////////////////////////////////////////////////////////

TMultiColumnStatisticsDescription::TMultiColumnStatisticsDescription(
        const std::string& name,
        const std::vector<std::string>& columns,
        const std::vector<EMultiColumnStatisticsType>& types)
    : Name_(name)
    , Columns_(columns)
    , Types_(types)
{}

TMultiColumnStatisticsDescription::TMultiColumnStatisticsDescription(const Ydb::Table::TableMultiColumnStatistics& proto)
    : TMultiColumnStatisticsDescription(FromProto(proto))
{}

TMultiColumnStatisticsDescription::TMultiColumnStatisticsDescription(const Ydb::Table::TableMultiColumnStatisticsDescription& proto)
    : TMultiColumnStatisticsDescription(FromProto(proto))
{}

template <typename TProto>
TMultiColumnStatisticsDescription TMultiColumnStatisticsDescription::FromProto(const TProto& proto) {
    std::vector<std::string> columns(proto.columns().begin(), proto.columns().end());
    std::vector<EMultiColumnStatisticsType> types;
    types.reserve(proto.types_size());
    for (const auto type : proto.types()) {
        switch (type) {
        case Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH:
            types.push_back(EMultiColumnStatisticsType::CountMinSketch);
            break;
        case Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM:
            types.push_back(EMultiColumnStatisticsType::EqHeightHistogram);
            break;
        default:
            types.push_back(EMultiColumnStatisticsType::Unknown);
            break;
        }
    }
    return TMultiColumnStatisticsDescription(proto.name(), columns, types);
}

const std::string& TMultiColumnStatisticsDescription::GetName() const {
    return Name_;
}

const std::vector<std::string>& TMultiColumnStatisticsDescription::GetColumns() const {
    return Columns_;
}

const std::vector<EMultiColumnStatisticsType>& TMultiColumnStatisticsDescription::GetTypes() const {
    return Types_;
}

void TMultiColumnStatisticsDescription::SerializeTo(Ydb::Table::TableMultiColumnStatistics& proto) const {
    proto.set_name(TStringType{Name_});
    for (const auto& column : Columns_) {
        proto.add_columns(TStringType{column});
    }
    for (const auto type : Types_) {
        switch (type) {
        case EMultiColumnStatisticsType::CountMinSketch:
            proto.add_types(Ydb::Table::TableMultiColumnStatistics::COUNT_MIN_SKETCH);
            break;
        case EMultiColumnStatisticsType::EqHeightHistogram:
            proto.add_types(Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM);
            break;
        case EMultiColumnStatisticsType::Unknown:
            proto.add_types(Ydb::Table::TableMultiColumnStatistics::STATISTIC_TYPE_UNSPECIFIED);
            break;
        }
    }
}

bool operator==(const TMultiColumnStatisticsDescription& lhs, const TMultiColumnStatisticsDescription& rhs) {
    return lhs.GetName() == rhs.GetName()
        && lhs.GetColumns() == rhs.GetColumns()
        && lhs.GetTypes() == rhs.GetTypes();
}

bool operator!=(const TMultiColumnStatisticsDescription& lhs, const TMultiColumnStatisticsDescription& rhs) {
    return !(lhs == rhs);
}

////////////////////////////////////////////////////////////////////////////////

TChangefeedDescription::TChangefeedDescription(const std::string& name, EChangefeedMode mode, EChangefeedFormat format)
    : Name_(name)
    , Mode_(mode)
    , Format_(format)
{}

TChangefeedDescription::TChangefeedDescription(const Ydb::Table::Changefeed& proto)
    : TChangefeedDescription(FromProto(proto))
{}

TChangefeedDescription::TChangefeedDescription(const Ydb::Table::ChangefeedDescription& proto)
    : TChangefeedDescription(FromProto(proto))
{}

TChangefeedDescription::TInitialScanProgress::TInitialScanProgress()
    : PartsTotal(0)
    , PartsCompleted(0)
{}

TChangefeedDescription::TInitialScanProgress::TInitialScanProgress(uint32_t total, uint32_t completed)
    : PartsTotal(total)
    , PartsCompleted(completed)
{}

TChangefeedDescription::TInitialScanProgress& TChangefeedDescription::TInitialScanProgress::operator+=(const TInitialScanProgress& other) {
    PartsTotal += other.PartsTotal;
    PartsCompleted += other.PartsCompleted;
    return *this;
}

uint32_t TChangefeedDescription::TInitialScanProgress::GetPartsTotal() const {
    return PartsTotal;
}

uint32_t TChangefeedDescription::TInitialScanProgress::GetPartsCompleted() const {
    return PartsCompleted;
}

float TChangefeedDescription::TInitialScanProgress::GetProgress() const {
    if (PartsTotal == 0) {
        return 0;
    }

    return 100 * float(PartsCompleted) / float(PartsTotal);
}

TChangefeedDescription& TChangefeedDescription::WithVirtualTimestamps() {
    VirtualTimestamps_ = true;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithSchemaChanges() {
    SchemaChanges_ = true;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithResolvedTimestamps(const TDuration& value) {
    ResolvedTimestamps_ = value;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithRetentionPeriod(const TDuration& value) {
    RetentionPeriod_ = value;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithInitialScan() {
    InitialScan_ = true;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithUserSIDs() {
    UserSIDs_ = true;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithTraceIds() {
    TraceIds_ = true;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::AddAttribute(const std::string& key, const std::string& value) {
    Attributes_[key] = value;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::SetAttributes(const std::unordered_map<std::string, std::string>& attrs) {
    Attributes_ = attrs;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::SetAttributes(std::unordered_map<std::string, std::string>&& attrs) {
    Attributes_ = std::move(attrs);
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithAwsRegion(const std::string& value) {
    AwsRegion_ = value;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithCompression(TChangefeedCompression compression) {
    Compression_ = std::move(compression);
    CompressionCodecValid_ = true;
    return *this;
}

TChangefeedDescription& TChangefeedDescription::WithTopicPartitioningMode(EChangefeedTopicPartitioningMode mode) {
    TopicPartitioningMode_ = mode;
    return *this;
}

const std::string& TChangefeedDescription::GetName() const {
    return Name_;
}

EChangefeedMode TChangefeedDescription::GetMode() const {
    return Mode_;
}

EChangefeedFormat TChangefeedDescription::GetFormat() const {
    return Format_;
}

EChangefeedState TChangefeedDescription::GetState() const {
    return State_;
}

bool TChangefeedDescription::GetVirtualTimestamps() const {
    return VirtualTimestamps_;
}

bool TChangefeedDescription::GetSchemaChanges() const {
    return SchemaChanges_;
}

const std::optional<TDuration>& TChangefeedDescription::GetResolvedTimestamps() const {
    return ResolvedTimestamps_;
}

bool TChangefeedDescription::GetInitialScan() const {
    return InitialScan_;
}

bool TChangefeedDescription::GetUserSIDs() const {
    return UserSIDs_;
}

bool TChangefeedDescription::GetTraceIds() const {
    return TraceIds_;
}

const std::unordered_map<std::string, std::string>& TChangefeedDescription::GetAttributes() const {
    return Attributes_;
}

const std::string& TChangefeedDescription::GetAwsRegion() const {
    return AwsRegion_;
}

const TChangefeedCompression& TChangefeedDescription::GetCompression() const {
    return Compression_;
}

const std::optional<EChangefeedTopicPartitioningMode>& TChangefeedDescription::GetTopicPartitioningMode() const {
    return TopicPartitioningMode_;
}

const std::optional<TChangefeedDescription::TInitialScanProgress>& TChangefeedDescription::GetInitialScanProgress() const {
    return InitialScanProgress_;
}

template <typename TProto>
TChangefeedDescription TChangefeedDescription::FromProto(const TProto& proto) {
    EChangefeedMode mode;
    switch (proto.mode()) {
    case Ydb::Table::ChangefeedMode::MODE_KEYS_ONLY:
        mode = EChangefeedMode::KeysOnly;
        break;
    case Ydb::Table::ChangefeedMode::MODE_UPDATES:
        mode = EChangefeedMode::Updates;
        break;
    case Ydb::Table::ChangefeedMode::MODE_NEW_IMAGE:
        mode = EChangefeedMode::NewImage;
        break;
    case Ydb::Table::ChangefeedMode::MODE_OLD_IMAGE:
        mode = EChangefeedMode::OldImage;
        break;
    case Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES:
        mode = EChangefeedMode::NewAndOldImages;
        break;
    default:
        mode = EChangefeedMode::Unknown;
        break;
    }

    EChangefeedFormat format;
    switch (proto.format()) {
    case Ydb::Table::ChangefeedFormat::FORMAT_JSON:
        format = EChangefeedFormat::Json;
        break;
    case Ydb::Table::ChangefeedFormat::FORMAT_DYNAMODB_STREAMS_JSON:
        format = EChangefeedFormat::DynamoDBStreamsJson;
        break;
    case Ydb::Table::ChangefeedFormat::FORMAT_DEBEZIUM_JSON:
        format = EChangefeedFormat::DebeziumJson;
        break;
    default:
        format = EChangefeedFormat::Unknown;
        break;
    }

    auto ret = TChangefeedDescription(proto.name(), mode, format);
    if (proto.virtual_timestamps()) {
        ret.WithVirtualTimestamps();
    }
    if (proto.schema_changes()) {
        ret.WithSchemaChanges();
    }
    if (proto.user_sids()) {
        ret.WithUserSIDs();
    }
    if (proto.trace_ids()) {
        ret.WithTraceIds();
    }
    switch (proto.topic_partitioning_mode()) {
    case Ydb::Table::ChangefeedTopicPartitioningMode::MODE_UNSPECIFIED:
        break;
    case Ydb::Table::ChangefeedTopicPartitioningMode::MODE_KEY_HASH:
        ret.WithTopicPartitioningMode(EChangefeedTopicPartitioningMode::KeyHash);
        break;
    case Ydb::Table::ChangefeedTopicPartitioningMode::MODE_KEY_RANGE:
        ret.WithTopicPartitioningMode(EChangefeedTopicPartitioningMode::KeyRange);
        break;
    default:
        ret.WithTopicPartitioningMode(EChangefeedTopicPartitioningMode::Unknown);
        break;
    }
    if (proto.has_resolved_timestamps_interval()) {
        ret.WithResolvedTimestamps(TDuration::MilliSeconds(
            ::google::protobuf::util::TimeUtil::DurationToMilliseconds(proto.resolved_timestamps_interval())));
    }
    if (!proto.aws_region().empty()) {
        ret.WithAwsRegion(proto.aws_region());
    }
    if (proto.has_compression()) {
        const auto& compression = proto.compression();
        switch (compression.codec_case()) {
        case Ydb::Table::ChangefeedCompression::kNone:
            ret.WithCompression(TChangefeedCompressionNone{});
            break;
        case Ydb::Table::ChangefeedCompression::kZstd:
            ret.WithCompression(TChangefeedCompressionZstd{
                compression.zstd().has_level()
                    ? std::make_optional(compression.zstd().level())
                    : std::nullopt
            });
            break;
        case Ydb::Table::ChangefeedCompression::CODEC_NOT_SET:
            ret.CompressionCodecValid_ = false;
            break;
        }
    }

    if constexpr (std::is_same_v<TProto, Ydb::Table::ChangefeedDescription>) {
        switch (proto.state()) {
        case Ydb::Table::ChangefeedDescription::STATE_ENABLED:
            ret.State_= EChangefeedState::Enabled;
            break;
        case Ydb::Table::ChangefeedDescription::STATE_DISABLED:
            ret.State_ = EChangefeedState::Disabled;
            break;
        case Ydb::Table::ChangefeedDescription::STATE_INITIAL_SCAN:
            ret.State_ = EChangefeedState::InitialScan;
            break;
        default:
            ret.State_ = EChangefeedState::Unknown;
            break;
        }

        if (proto.has_initial_scan_progress()) {
            ret.InitialScanProgress_ = std::make_optional<TInitialScanProgress>(
                proto.initial_scan_progress().parts_total(),
                proto.initial_scan_progress().parts_completed()
            );
        }
    }

    for (const auto& [key, value] : proto.attributes()) {
        ret.Attributes_[key] = value;
    }

    return ret;
}

template <typename TProto>
void TChangefeedDescription::SerializeCommonFields(TProto& proto) const {
    proto.set_name(TStringType{Name_});
    proto.set_virtual_timestamps(VirtualTimestamps_);
    proto.set_schema_changes(SchemaChanges_);
    proto.set_aws_region(TStringType{AwsRegion_});
    proto.set_user_sids(UserSIDs_);
    proto.set_trace_ids(TraceIds_);

    proto.clear_topic_partitioning_mode();
    if (TopicPartitioningMode_) {
        switch (*TopicPartitioningMode_) {
        case EChangefeedTopicPartitioningMode::KeyHash:
            proto.set_topic_partitioning_mode(Ydb::Table::ChangefeedTopicPartitioningMode::MODE_KEY_HASH);
            break;
        case EChangefeedTopicPartitioningMode::KeyRange:
            proto.set_topic_partitioning_mode(Ydb::Table::ChangefeedTopicPartitioningMode::MODE_KEY_RANGE);
            break;
        case EChangefeedTopicPartitioningMode::Unknown:
            break;
        }
    }

    proto.clear_compression();
    if (!CompressionCodecValid_) {
        proto.mutable_compression();
    } else {
        std::visit(TOverloaded{
            [](const TChangefeedCompressionNone&) {},
            [&](const TChangefeedCompressionZstd& zstdSettings) {
                auto& zstd = *proto.mutable_compression()->mutable_zstd();
                if (zstdSettings.Level) {
                    zstd.set_level(*zstdSettings.Level);
                }
            }
        }, Compression_);
    }

    switch (Mode_) {
    case EChangefeedMode::KeysOnly:
        proto.set_mode(Ydb::Table::ChangefeedMode::MODE_KEYS_ONLY);
        break;
    case EChangefeedMode::Updates:
        proto.set_mode(Ydb::Table::ChangefeedMode::MODE_UPDATES);
        break;
    case EChangefeedMode::NewImage:
        proto.set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_IMAGE);
        break;
    case EChangefeedMode::OldImage:
        proto.set_mode(Ydb::Table::ChangefeedMode::MODE_OLD_IMAGE);
        break;
    case EChangefeedMode::NewAndOldImages:
        proto.set_mode(Ydb::Table::ChangefeedMode::MODE_NEW_AND_OLD_IMAGES);
        break;
    case EChangefeedMode::Unknown:
        break;
    }

    switch (Format_) {
    case EChangefeedFormat::Json:
        proto.set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
        break;
    case EChangefeedFormat::DynamoDBStreamsJson:
        proto.set_format(Ydb::Table::ChangefeedFormat::FORMAT_DYNAMODB_STREAMS_JSON);
        break;
    case EChangefeedFormat::DebeziumJson:
        proto.set_format(Ydb::Table::ChangefeedFormat::FORMAT_DEBEZIUM_JSON);
        break;
    case EChangefeedFormat::Unknown:
        break;
    }

    if (ResolvedTimestamps_) {
        SetDuration(*ResolvedTimestamps_, *proto.mutable_resolved_timestamps_interval());
    }

    for (const auto& [key, value] : Attributes_) {
        (*proto.mutable_attributes())[key] = value;
    }
}

void TChangefeedDescription::SerializeTo(Ydb::Table::Changefeed& proto) const {
    SerializeCommonFields(proto);
    proto.set_initial_scan(InitialScan_);

    if (RetentionPeriod_) {
        SetDuration(*RetentionPeriod_, *proto.mutable_retention_period());
    }
}

void TChangefeedDescription::SerializeTo(Ydb::Table::ChangefeedDescription& proto) const {
    SerializeCommonFields(proto);

    switch (State_) {
    case EChangefeedState::Enabled:
        proto.set_state(Ydb::Table::ChangefeedDescription_State::ChangefeedDescription_State_STATE_ENABLED);
        break;
    case EChangefeedState::Disabled:
        proto.set_state(Ydb::Table::ChangefeedDescription_State::ChangefeedDescription_State_STATE_DISABLED);
        break;
    case EChangefeedState::InitialScan:
        proto.set_state(Ydb::Table::ChangefeedDescription_State::ChangefeedDescription_State_STATE_INITIAL_SCAN);
        break;
    case EChangefeedState::Unknown:
        break;
    }
}

std::string TChangefeedDescription::ToString() const {
    TString result;
    TStringOutput out(result);
    Out(out);
    return result;
}

void TChangefeedDescription::Out(IOutputStream& o) const {
    o << "{ name: \"" << Name_ << "\""
      << ", mode: " << Mode_ << ""
      << ", format: " << Format_ << ""
      << ", virtual_timestamps: " << (VirtualTimestamps_ ? "on": "off") << ""
      << ", schema_changes: " << (SchemaChanges_ ? "on": "off") << "";

    if (const auto* zstd = std::get_if<TChangefeedCompressionZstd>(&Compression_)) {
        o << ", compression: zstd";
        if (zstd->Level) {
            o << ", compression_level: " << *zstd->Level;
        }
    }

    if (ResolvedTimestamps_) {
        o << ", resolved_timestamps: " << *ResolvedTimestamps_;
    }

    if (TopicPartitioningMode_) {
        o << ", topic_partitioning_mode: " << *TopicPartitioningMode_;
    }

    if (RetentionPeriod_) {
        o << ", retention_period: " << *RetentionPeriod_;
    }

    if (!AwsRegion_.empty()) {
        o << ", aws_region: " << AwsRegion_;
    }

    if (InitialScanProgress_) {
        o << ", initial_scan_progress: " << InitialScanProgress_->GetProgress() << "%";
    }

    o << " }";
}

bool operator==(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs) {
    return lhs.GetName() == rhs.GetName()
        && lhs.GetMode() == rhs.GetMode()
        && lhs.GetFormat() == rhs.GetFormat()
        && lhs.GetVirtualTimestamps() == rhs.GetVirtualTimestamps()
        && lhs.GetSchemaChanges() == rhs.GetSchemaChanges()
        && lhs.GetResolvedTimestamps() == rhs.GetResolvedTimestamps()
        && lhs.GetAwsRegion() == rhs.GetAwsRegion()
        && lhs.GetCompression() == rhs.GetCompression()
        && lhs.CompressionCodecValid_ == rhs.CompressionCodecValid_
        && lhs.GetTopicPartitioningMode() == rhs.GetTopicPartitioningMode();
}

bool operator!=(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs) {
    return !(lhs == rhs);
}

////////////////////////////////////////////////////////////////////////////////

TTtlTierSettings::TTtlTierSettings(const TExpression& expression, const TAction& action)
    : Expression_(expression)
    , Action_(action)
{ }

std::optional<TTtlTierSettings> TTtlTierSettings::FromProto(const Ydb::Table::TtlTier& tier) {
    std::optional<TExpression> expression;
    switch (tier.expression_case()) {
    case Ydb::Table::TtlTier::kDateTypeColumn:
        expression = TDateTypeColumnModeSettings(
            tier.date_type_column().column_name(), TDuration::Seconds(tier.date_type_column().expire_after_seconds()));
        break;
    case Ydb::Table::TtlTier::kValueSinceUnixEpoch:
        expression = TValueSinceUnixEpochModeSettings(tier.value_since_unix_epoch().column_name(),
            TProtoAccessor::FromProto(tier.value_since_unix_epoch().column_unit()),
            TDuration::Seconds(tier.value_since_unix_epoch().expire_after_seconds()));
        break;
    case Ydb::Table::TtlTier::EXPRESSION_NOT_SET:
        return std::nullopt;
    }

    TAction action;

    switch (tier.action_case()) {
    case Ydb::Table::TtlTier::kDelete:
        action = TTtlDeleteAction();
        break;
    case Ydb::Table::TtlTier::kEvictToExternalStorage:
        action = TTtlEvictToExternalStorageAction(tier.evict_to_external_storage().storage(),
            tier.evict_to_external_storage().has_object_key_prefix()
                ? std::make_optional(tier.evict_to_external_storage().object_key_prefix()) : std::nullopt);
        break;
    case Ydb::Table::TtlTier::ACTION_NOT_SET:
        return std::nullopt;
    }

    return TTtlTierSettings(std::move(*expression), std::move(action));
}

void TTtlTierSettings::SerializeTo(Ydb::Table::TtlTier& proto) const {
    std::visit(TOverloaded{
            [&proto](const TDateTypeColumnModeSettings& expr) { expr.SerializeTo(*proto.mutable_date_type_column()); },
            [&proto](const TValueSinceUnixEpochModeSettings& expr) { expr.SerializeTo(*proto.mutable_value_since_unix_epoch()); },
        },
        Expression_);

    std::visit(TOverloaded{
            [&proto](const TTtlDeleteAction&) { proto.mutable_delete_(); },
            [&proto](const TTtlEvictToExternalStorageAction& action) { action.SerializeTo(*proto.mutable_evict_to_external_storage()); },
        },
        Action_);
}

const TTtlTierSettings::TExpression& TTtlTierSettings::GetExpression() const {
    return Expression_;
}

const TTtlTierSettings::TAction& TTtlTierSettings::GetAction() const {
    return Action_;
}

TDateTypeColumnModeSettings::TDateTypeColumnModeSettings(const std::string& columnName, const TDuration& applyAfter)
    : ColumnName_(columnName)
    , ApplyAfter_(applyAfter)
{}

void TDateTypeColumnModeSettings::SerializeTo(Ydb::Table::DateTypeColumnModeSettings& proto) const {
    proto.set_column_name(TStringType{ColumnName_});
    proto.set_expire_after_seconds(ApplyAfter_.Seconds());
}

const std::string& TDateTypeColumnModeSettings::GetColumnName() const {
    return ColumnName_;
}

const TDuration& TDateTypeColumnModeSettings::GetExpireAfter() const {
    return ApplyAfter_;
}

TValueSinceUnixEpochModeSettings::TValueSinceUnixEpochModeSettings(const std::string& columnName, EUnit columnUnit, const TDuration& applyAfter)
    : ColumnName_(columnName)
    , ColumnUnit_(columnUnit)
    , ApplyAfter_(applyAfter)
{}

void TValueSinceUnixEpochModeSettings::SerializeTo(Ydb::Table::ValueSinceUnixEpochModeSettings& proto) const {
    proto.set_column_name(TStringType{ColumnName_});
    proto.set_column_unit(TProtoAccessor::GetProto(ColumnUnit_));
    proto.set_expire_after_seconds(ApplyAfter_.Seconds());
}

const std::string& TValueSinceUnixEpochModeSettings::GetColumnName() const {
    return ColumnName_;
}

TValueSinceUnixEpochModeSettings::EUnit TValueSinceUnixEpochModeSettings::GetColumnUnit() const {
    return ColumnUnit_;
}

const TDuration& TValueSinceUnixEpochModeSettings::GetExpireAfter() const {
    return ApplyAfter_;
}

void TValueSinceUnixEpochModeSettings::Out(IOutputStream& out, EUnit unit) {
#define PRINT_UNIT(x) \
    case EUnit::x: \
        out << #x; \
        break

    switch (unit) {
    PRINT_UNIT(Seconds);
    PRINT_UNIT(MilliSeconds);
    PRINT_UNIT(MicroSeconds);
    PRINT_UNIT(NanoSeconds);
    PRINT_UNIT(Unknown);
    }

#undef PRINT_UNIT
}

std::string TValueSinceUnixEpochModeSettings::ToString(EUnit unit) {
    TString result;
    TStringOutput out(result);
    Out(out, unit);
    return result;
}

TValueSinceUnixEpochModeSettings::EUnit TValueSinceUnixEpochModeSettings::UnitFromString(const std::string& value) {
    const auto norm = NUtils::ToLower(value);

    if (norm == "s" || norm == "sec" || norm == "seconds") {
        return EUnit::Seconds;
    } else if (norm == "ms" || norm == "msec" || norm == "milliseconds") {
        return EUnit::MilliSeconds;
    } else if (norm == "us" || norm == "usec" || norm == "microseconds") {
        return EUnit::MicroSeconds;
    } else if (norm == "ns" || norm == "nsec" || norm == "nanoseconds") {
        return EUnit::NanoSeconds;
    }

    return EUnit::Unknown;
}

TTtlEvictToExternalStorageAction::TTtlEvictToExternalStorageAction(const std::string& storageName)
    : Storage_(storageName)
{}

TTtlEvictToExternalStorageAction::TTtlEvictToExternalStorageAction(
    const std::string& storageName, const std::optional<std::string>& objectKeyPrefix)
    : Storage_(storageName)
    , ObjectKeyPrefix_(objectKeyPrefix)
{}

void TTtlEvictToExternalStorageAction::SerializeTo(Ydb::Table::EvictionToExternalStorageSettings& proto) const {
    proto.set_storage(Storage_);
    if (ObjectKeyPrefix_) {
        proto.set_object_key_prefix(*ObjectKeyPrefix_);
    } else {
        proto.clear_object_key_prefix();
    }
}

const std::optional<std::string>& TTtlEvictToExternalStorageAction::GetObjectKeyPrefix() const {
    return ObjectKeyPrefix_;
}

std::string TTtlEvictToExternalStorageAction::GetStorage() const {
    return Storage_;
}

TTtlSettings::TTtlSettings(const std::vector<TTtlTierSettings>& tiers)
    : Tiers_(tiers)
{}

TTtlSettings::TTtlSettings(const std::string& columnName, const TDuration& expireAfter)
    : TTtlSettings({TTtlTierSettings(TDateTypeColumnModeSettings(columnName, expireAfter), TTtlDeleteAction())})
{}

TTtlSettings::TTtlSettings(const Ydb::Table::DateTypeColumnModeSettings& mode, ui32 runIntervalSeconds)
    : TTtlSettings(mode.column_name(), TDuration::Seconds(mode.expire_after_seconds()))
{
    RunInterval_ = TDuration::Seconds(runIntervalSeconds);
}

const TDateTypeColumnModeSettings& TTtlSettings::GetDateTypeColumn() const {
    return std::get<TDateTypeColumnModeSettings>(Tiers_.front().GetExpression());
}

TTtlSettings::TTtlSettings(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter)
    : TTtlSettings({TTtlTierSettings(TValueSinceUnixEpochModeSettings(columnName, columnUnit, expireAfter), TTtlDeleteAction())})
{}

TTtlSettings::TTtlSettings(const Ydb::Table::ValueSinceUnixEpochModeSettings& mode, ui32 runIntervalSeconds)
    : TTtlSettings(mode.column_name(), TProtoAccessor::FromProto(mode.column_unit()), TDuration::Seconds(mode.expire_after_seconds()))
{
    RunInterval_ = TDuration::Seconds(runIntervalSeconds);
}

const TValueSinceUnixEpochModeSettings& TTtlSettings::GetValueSinceUnixEpoch() const {
    return std::get<TValueSinceUnixEpochModeSettings>(Tiers_.front().GetExpression());
}

std::optional<TTtlSettings> TTtlSettings::FromProto(const Ydb::Table::TtlSettings& proto) {
    switch(proto.mode_case()) {
    case Ydb::Table::TtlSettings::kDateTypeColumn:
        return TTtlSettings(proto.date_type_column(), proto.run_interval_seconds());
    case Ydb::Table::TtlSettings::kValueSinceUnixEpoch:
        return TTtlSettings(proto.value_since_unix_epoch(), proto.run_interval_seconds());
    case Ydb::Table::TtlSettings::kTieredTtl: {
        std::vector<TTtlTierSettings> tiers;
        for (const auto& tier : proto.tiered_ttl().tiers()) {
            if (auto deserialized = TTtlTierSettings::FromProto(tier)) {
                tiers.emplace_back(std::move(*deserialized));
            } else {
                return std::nullopt;
            }
        }
        auto settings = TTtlSettings(std::move(tiers));
        settings.SetRunInterval(TDuration::Seconds(proto.run_interval_seconds()));
        return settings;
    }
    case Ydb::Table::TtlSettings::MODE_NOT_SET:
        return std::nullopt;
    }
}

void TTtlSettings::SerializeTo(Ydb::Table::TtlSettings& proto) const {
    if (Tiers_.size() == 1 && std::holds_alternative<TTtlDeleteAction>(Tiers_.back().GetAction())) {
        // serialize DELETE-only TTL to legacy format for backwards-compatibility
        std::visit(TOverloaded{
                [&proto](const TDateTypeColumnModeSettings& expr) { expr.SerializeTo(*proto.mutable_date_type_column()); },
                [&proto](const TValueSinceUnixEpochModeSettings& expr) { expr.SerializeTo(*proto.mutable_value_since_unix_epoch()); },
            },
            Tiers_.front().GetExpression());
    } else {
        for (const auto& tier : Tiers_) {
            tier.SerializeTo(*proto.mutable_tiered_ttl()->add_tiers());
        }
    }

    if (RunInterval_) {
        proto.set_run_interval_seconds(RunInterval_.Seconds());
    }
}

TTtlSettings::EMode TTtlSettings::GetMode() const {
    return static_cast<EMode>(Tiers_.front().GetExpression().index());
}

TTtlSettings& TTtlSettings::SetRunInterval(const TDuration& value) {
    RunInterval_ = value;
    return *this;
}

const TDuration& TTtlSettings::GetRunInterval() const {
    return RunInterval_;
}

const std::vector<TTtlTierSettings>& TTtlSettings::GetTiers() const {
    return Tiers_;
}

TAlterTtlSettings::EAction TAlterTtlSettings::GetAction() const {
    return static_cast<EAction>(Action_.index());
}

const TTtlSettings& TAlterTtlSettings::GetTtlSettings() const {
    return std::get<TTtlSettings>(Action_);
}

class TAlterTtlSettingsBuilder::TImpl {
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

public:
    TImpl() { }

    void Drop() {
        AlterTtlSettings_ = TAlterTtlSettings::Drop();
    }

    void Set(TTtlSettings&& settings) {
        AlterTtlSettings_ = TAlterTtlSettings::Set(std::move(settings));
    }

    void Set(const TTtlSettings& settings) {
        AlterTtlSettings_ = TAlterTtlSettings::Set(settings);
    }

    const std::optional<TAlterTtlSettings>& GetAlterTtlSettings() const {
        return AlterTtlSettings_;
    }

private:
    std::optional<TAlterTtlSettings> AlterTtlSettings_;
};

TAlterTtlSettingsBuilder::TAlterTtlSettingsBuilder(TAlterTableSettings& parent)
    : Parent_(parent)
    , Impl_(std::make_shared<TImpl>())
{ }

TAlterTtlSettingsBuilder& TAlterTtlSettingsBuilder::Drop() {
    Impl_->Drop();
    return *this;
}

TAlterTtlSettingsBuilder& TAlterTtlSettingsBuilder::Set(TTtlSettings&& settings) {
    Impl_->Set(std::move(settings));
    return *this;
}

TAlterTtlSettingsBuilder& TAlterTtlSettingsBuilder::Set(const TTtlSettings& settings) {
    Impl_->Set(settings);
    return *this;
}

TAlterTtlSettingsBuilder& TAlterTtlSettingsBuilder::Set(const std::string& columnName, const TDuration& expireAfter) {
    return Set(TTtlSettings(columnName, expireAfter));
}

TAlterTtlSettingsBuilder& TAlterTtlSettingsBuilder::Set(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter) {
    return Set(TTtlSettings(columnName, columnUnit, expireAfter));
}

TAlterTableSettings& TAlterTtlSettingsBuilder::EndAlterTtlSettings() {
    return Parent_.AlterTtlSettings(Impl_->GetAlterTtlSettings());
}

/**
 * The implementation of the builder for the metrics configuration
 * for the ALTER TABLE request.
 */
class TAlterMetricsSettingsBuilder::TImpl {
public:
    /**
     * Configure the ALTER TABLE request to remove the metrics configuration.
     */
    void Drop() {
        AlterMetricsSettings_ = TAlterMetricsSettings::Drop();
    }

    /**
     * Configure the ALTER TABLE request to use the given metrics configuration.
     *
     * @param[in] settings The metrics configuration to use
     */
    void Set(TMetricsSettings&& settings) {
        AlterMetricsSettings_ = TAlterMetricsSettings::Set(std::move(settings));
    }

    /**
     * Configure the ALTER TABLE request to use the given metrics configuration.
     *
     * @param[in] settings The metrics configuration to use
     */
    void Set(const TMetricsSettings& settings) {
        AlterMetricsSettings_ = TAlterMetricsSettings::Set(settings);
    }

    /**
     * Return the current metrics configuration.
     *
     * @return The current metrics configuration
     */
    const std::optional<TAlterMetricsSettings>& GetAlterMetricsSettings() const {
        return AlterMetricsSettings_;
    }

private:
    std::optional<TAlterMetricsSettings> AlterMetricsSettings_;
};

TAlterMetricsSettingsBuilder::TAlterMetricsSettingsBuilder(TAlterTableSettings& parent)
    : Parent_(parent)
    , Impl_(std::make_shared<TImpl>())
{ }

TAlterMetricsSettingsBuilder& TAlterMetricsSettingsBuilder::Drop() {
    Impl_->Drop();
    return *this;
}

TAlterMetricsSettingsBuilder& TAlterMetricsSettingsBuilder::Set(TMetricsSettings&& settings) {
    Impl_->Set(std::move(settings));
    return *this;
}

TAlterMetricsSettingsBuilder& TAlterMetricsSettingsBuilder::Set(const TMetricsSettings& settings) {
    Impl_->Set(settings);
    return *this;
}

TAlterMetricsSettingsBuilder& TAlterMetricsSettingsBuilder::Set(TMetricsSettings::EMetricsLevel metricsLevel) {
    return Set(TMetricsSettings(metricsLevel));
}

TAlterTableSettings& TAlterMetricsSettingsBuilder::EndAlterMetricsSettings() {
    return Parent_.SetAlterMetricsSettings(Impl_->GetAlterMetricsSettings());
}

class TAlterTableSettings::TImpl {
public:
    TImpl() { }

    void SetAlterTtlSettings(const std::optional<TAlterTtlSettings>& value) {
        AlterTtlSettings_ = value;
    }

    const std::optional<TAlterTtlSettings>& GetAlterTtlSettings() const {
        return AlterTtlSettings_;
    }

    /**
     * Update the metrics configuration for the ALTER TABLE request.
     *
     * @param[in] settings The metrics configuration to use
     */
    void SetAlterMetricsSettings(const std::optional<TAlterMetricsSettings>& settings) {
        AlterMetricsSettings_ = settings;
    }

    /**
     * Return the current metrics configuration for the ALTER TABLE request.
     *
     * @return The current metrics configuration
     */
    const std::optional<TAlterMetricsSettings>& GetAlterMetricsSettings() const {
        return AlterMetricsSettings_;
    }

private:
    std::optional<TAlterTtlSettings> AlterTtlSettings_;
    std::optional<TAlterMetricsSettings> AlterMetricsSettings_;
};

TAlterTableSettings::TAlterTableSettings()
    : Impl_(std::make_shared<TImpl>())
{ }

TAlterTableSettings& TAlterTableSettings::AlterTtlSettings(const std::optional<TAlterTtlSettings>& value) {
    Impl_->SetAlterTtlSettings(value);
    return *this;
}

const std::optional<TAlterTtlSettings>& TAlterTableSettings::GetAlterTtlSettings() const {
    return Impl_->GetAlterTtlSettings();
}

const std::optional<TAlterMetricsSettings>& TAlterTableSettings::GetAlterMetricsSettings() const {
    return Impl_->GetAlterMetricsSettings();
}

TAlterTableSettings& TAlterTableSettings::SetAlterMetricsSettings(
    const std::optional<TAlterMetricsSettings>& settings
) {
    Impl_->SetAlterMetricsSettings(settings);
    return *this;
}

////////////////////////////////////////////////////////////////////////////////

TReadReplicasSettings::TReadReplicasSettings(EMode mode, uint64_t readReplicasCount)
    : Mode_(mode)
    , ReadReplicasCount_(readReplicasCount)
{}

TReadReplicasSettings::EMode TReadReplicasSettings::GetMode() const {
    return Mode_;
}

uint64_t TReadReplicasSettings::GetReadReplicasCount() const {
    return ReadReplicasCount_;
}

TMetricsSettings::TMetricsSettings(EMetricsLevel metricsLevel)
    : MetricsLevel_(metricsLevel) {
}

TMetricsSettings::EMetricsLevel TMetricsSettings::GetMetricsLevel() const {
    return MetricsLevel_;
}

////////////////////////////////////////////////////////////////////////////////

TBulkUpsertResult::TBulkUpsertResult(TStatus&& status)
    : TStatus(std::move(status))
{}

TReadRowsResult::TReadRowsResult(TStatus&& status)
    : TStatus(std::move(status))
    , ResultSet(Ydb::ResultSet{})
{}

TReadRowsResult::TReadRowsResult(TStatus&& status, TResultSet&& resultSet)
    : TStatus(std::move(status))
    , ResultSet(std::move(resultSet))
{}

////////////////////////////////////////////////////////////////////////////////

class TExternalDataSourceDescription::TImpl {
    Ydb::Table::DescribeExternalDataSourceResult Proto_;

public:
    TImpl(Ydb::Table::DescribeExternalDataSourceResult&& description)
        : Proto_(std::move(description))
    {}

    const Ydb::Table::DescribeExternalDataSourceResult& GetProto() const {
        return Proto_;
    }
};

TExternalDataSourceDescription::TExternalDataSourceDescription(Ydb::Table::DescribeExternalDataSourceResult&& description)
    : Impl_(std::make_shared<TImpl>(std::move(description)))
{
}

const Ydb::Table::DescribeExternalDataSourceResult& TExternalDataSourceDescription::GetProto() const {
    return Impl_->GetProto();
}

TDescribeExternalDataSourceResult::TDescribeExternalDataSourceResult(TStatus&& status, Ydb::Table::DescribeExternalDataSourceResult&& description)
    : NScheme::TDescribePathResult(std::move(status), description.self())
    , ExternalDataSourceDescription_(std::move(description))
{}

TExternalDataSourceDescription TDescribeExternalDataSourceResult::GetExternalDataSourceDescription() const {
    CheckStatusOk("TDescribeExternalDataSourceResult::GetExternalDataSourceDescription");
    return ExternalDataSourceDescription_;
}

////////////////////////////////////////////////////////////////////////////////

class TExternalTableDescription::TImpl {
    Ydb::Table::DescribeExternalTableResult Proto_;

public:
    TImpl(Ydb::Table::DescribeExternalTableResult&& description)
        : Proto_(std::move(description))
    {}

    const Ydb::Table::DescribeExternalTableResult& GetProto() const {
        return Proto_;
    }
};

TExternalTableDescription::TExternalTableDescription(Ydb::Table::DescribeExternalTableResult&& description)
    : Impl_(std::make_shared<TImpl>(std::move(description)))
{
}

const Ydb::Table::DescribeExternalTableResult& TExternalTableDescription::GetProto() const {
    return Impl_->GetProto();
}

TDescribeExternalTableResult::TDescribeExternalTableResult(TStatus&& status, Ydb::Table::DescribeExternalTableResult&& description)
    : NScheme::TDescribePathResult(std::move(status), description.self())
    , ExternalTableDescription_(std::move(description))
{}

TExternalTableDescription TDescribeExternalTableResult::GetExternalTableDescription() const {
    CheckStatusOk("TDescribeExternalTableResult::GetExternalTableDescription");
    return ExternalTableDescription_;
}

////////////////////////////////////////////////////////////////////////////////

class TSystemViewDescription::TImpl {

    TImpl(const Ydb::Table::DescribeSystemViewResult& proto)
    {
        // system view id
        SysViewId_ = proto.sys_view_id();
        SysViewName_ = proto.sys_view_name();

        // primary key
        for (const auto& pk : proto.primary_key()) {
            PrimaryKey_.push_back(pk);
        }

        // columns
        for (const auto& col : proto.columns()) {
            std::optional<bool> not_null;
            if (col.has_not_null()) {
                not_null = col.not_null();
            }

            Columns_.emplace_back(col.name(), col.type(), "", not_null);
        }

        // attributes
        for (auto [key, value] : proto.attributes()) {
            Attributes_[key] = value;
        }
    }

public:
    TImpl() = default;

    TImpl(Ydb::Table::DescribeSystemViewResult&& desc)
        : TImpl(desc)
    {
        Proto_ = std::move(desc);
    }

    const Ydb::Table::DescribeSystemViewResult& GetProto() const {
        return Proto_;
    }

    uint64_t GetSysViewId() const {
        return SysViewId_;
    }

    const std::string& GetSysViewName() const {
        return SysViewName_;
    }

    const std::vector<std::string>& GetPrimaryKeyColumns() const {
        return PrimaryKey_;
    }

    const std::vector<TTableColumn>& GetColumns() const {
        return Columns_;
    }

    const std::unordered_map<std::string, std::string>& GetAttributes() const {
        return Attributes_;
    }

private:
    Ydb::Table::DescribeSystemViewResult Proto_;

    uint64_t SysViewId_;
    std::string SysViewName_;
    std::vector<std::string> PrimaryKey_;
    std::vector<TTableColumn> Columns_;
    std::unordered_map<std::string, std::string> Attributes_;
};

TSystemViewDescription::TSystemViewDescription()
    : Impl_(new TImpl)
{
}

TSystemViewDescription::TSystemViewDescription(Ydb::Table::DescribeSystemViewResult&& desc)
    : Impl_(new TImpl(std::move(desc)))
{
}

uint64_t TSystemViewDescription::GetSysViewId() const {
    return Impl_->GetSysViewId();
}

const std::string& TSystemViewDescription::GetSysViewName() const {
    return Impl_->GetSysViewName();
}

const std::vector<std::string>& TSystemViewDescription::GetPrimaryKeyColumns() const {
    return Impl_->GetPrimaryKeyColumns();
}

std::vector<TTableColumn> TSystemViewDescription::GetTableColumns() const {
    return Impl_->GetColumns();
}

const std::unordered_map<std::string, std::string>& TSystemViewDescription::GetAttributes() const {
    return Impl_->GetAttributes();
}

const Ydb::Table::DescribeSystemViewResult& TSystemViewDescription::GetProto() const {
    return Impl_->GetProto();
}

TDescribeSystemViewResult::TDescribeSystemViewResult(TStatus&& status, Ydb::Table::DescribeSystemViewResult&& desc)
    : NScheme::TDescribePathResult(std::move(status), desc.self())
    , SystemViewDescription_(std::move(desc))
{}

TSystemViewDescription TDescribeSystemViewResult::GetSystemViewDescription() const {
    CheckStatusOk("TDescribeSystemViewResult::GetSystemViewDescription");
    return SystemViewDescription_;
}

} // namespace NTable
} // namespace NYdb
