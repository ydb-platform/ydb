#pragma once

#include "fwd.h"

#include "table_enum.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/retry/retry.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/query_stats/stats.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/tx/tx.h>

#include <cstdint>
#include <memory>
#include <variant>

namespace Ydb {
namespace Table {

class StorageSettings;
class ColumnFamily;
class CreateTableRequest;
class Changefeed;
class ChangefeedDescription;
class DescribeExternalDataSourceResult;
class DescribeExternalTableResult;
class DescribeSystemViewResult;
class DescribeTableResult;
class ExplicitPartitions;
class GlobalIndexSettings;
class VectorIndexSettings;
class KMeansTreeSettings;
class FulltextIndexSettings;
class PartitioningSettings;
class ReadReplicasSettings;
class MetricsSettings;
class DateTypeColumnModeSettings;
class TtlSettings;
class TtlTier;
class TableIndex;
class TableIndexDescription;
class TableMultiColumnStatistics;
class TableMultiColumnStatisticsDescription;
class ValueSinceUnixEpochModeSettings;
class EvictionToExternalStorageSettings;
class CompactItem;
class LocalBloomFilterIndex;
class LocalBloomNgramFilterIndex;

} // namespace Table
} // namespace Ydb

namespace NYdb::inline Dev {

namespace NRetry::Async {
    template <typename TClient, typename TOperation, bool WithSession>
    class TRetryContext;
} // namespace NRetry::Async

namespace NRetry::Sync {
    template <typename TClient, typename TOperation, bool WithSession>
    class TRetryContext;
} // namespace NRetry::Sync

namespace NRetry {
template <typename TClient>
class TRetryDeadlineHelper;
class TBulkUpsertRetryState;
} // namespace NRetry

namespace NScheme {
struct TPermissions;
} // namespace NScheme

namespace NTable {

////////////////////////////////////////////////////////////////////////////////

class TKeyBound {
public:
    static TKeyBound Inclusive(const TValue& value) {
        return TKeyBound(value, true);
    }

    static TKeyBound Exclusive(const TValue& value) {
        return TKeyBound(value, false);
    }

    bool IsInclusive() const {
        return Equal_;
    }

    const TValue& GetValue() const {
        return Value_;
    }
private:
    TKeyBound(const TValue& value, bool equal = false)
        : Value_(value)
        , Equal_(equal)
    {}
    TValue Value_;
    bool Equal_;
};

class TKeyRange {
public:
    TKeyRange(const std::optional<TKeyBound>& from, const std::optional<TKeyBound>& to)
        : From_(from)
        , To_(to) {}

    const std::optional<TKeyBound>& From() const {
        return From_;
    }

    const std::optional<TKeyBound>& To() const {
        return To_;
    }
private:
    std::optional<TKeyBound> From_;
    std::optional<TKeyBound> To_;
};

struct TSequenceDescription {
    struct TSetVal {
        int64_t NextValue;
        bool NextUsed;
    };
    std::optional<TSetVal> SetVal;
    // Name of the sequence: serial columns use `_serial_column_<column>` by default, while
    // sequences provisioned for index columns have their own names.
    std::string Name;
    std::optional<int64_t> MinValue;
    std::optional<int64_t> MaxValue;
    std::optional<int64_t> StartValue;
    std::optional<uint64_t> Cache;
    std::optional<int64_t> Increment;
    std::optional<bool> Cycle;
    std::optional<TType> DataType;
};

struct TTableColumn {
    std::string Name;
    TType Type;
    std::string Family;
    std::optional<bool> NotNull;
    std::optional<TSequenceDescription> SequenceDescription;

    TTableColumn() = default;

    TTableColumn(std::string name,
                 TType type,
                 std::string family = std::string(),
                 std::optional<bool> notNull = std::nullopt,
                 std::optional<TSequenceDescription> sequenceDescription = std::nullopt)
        : Name(std::move(name))
        , Type(std::move(type))
        , Family(std::move(family))
        , NotNull(std::move(notNull))
        , SequenceDescription(std::move(sequenceDescription))
    { }

    // Conversion from TColumn for API compatibility
    TTableColumn(const TColumn& column)
        : Name(column.Name)
        , Type(column.Type)
    { }

    // Conversion from TColumn for API compatibility
    TTableColumn(TColumn&& column)
        : Name(std::move(column.Name))
        , Type(std::move(column.Type))
    { }

    // Conversion to TColumn for API compatibility
    operator TColumn() const {
        return TColumn(Name, Type);
    }
};

struct TAlterTableColumn {
    std::string Name;
    std::string Family;

    TAlterTableColumn() = default;

    explicit TAlterTableColumn(std::string name)
        : Name(std::move(name))
    { }

    TAlterTableColumn(std::string name, std::string family)
        : Name(std::move(name))
        , Family(std::move(family))
    { }
};

////////////////////////////////////////////////////////////////////////////////

//! Represents table partitioning settings
class TPartitioningSettings {
public:
    TPartitioningSettings();
    explicit TPartitioningSettings(const Ydb::Table::PartitioningSettings& proto);

    const Ydb::Table::PartitioningSettings& GetProto() const;

    std::optional<bool> GetPartitioningBySize() const;
    std::optional<bool> GetPartitioningByLoad() const;
    uint64_t GetPartitionSizeMb() const;
    uint64_t GetMinPartitionsCount() const;
    uint64_t GetMaxPartitionsCount() const;

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

struct TExplicitPartitions {
    using TSelf = TExplicitPartitions;

    //! Appends a primary-key boundary between initial partitions.
    FLUENT_SETTING_VECTOR(TValue, SplitPoints);

    static TExplicitPartitions FromProto(const Ydb::Table::ExplicitPartitions& proto);

    void SerializeTo(Ydb::Table::ExplicitPartitions& proto) const;
};

//! Represents table read replicas settings
class TReadReplicasSettings {
public:
    enum class EMode {
        PerAz = 0,
        AnyAz = 1
    };

    TReadReplicasSettings(EMode mode, uint64_t readReplicasCount);

    EMode GetMode() const;
    uint64_t GetReadReplicasCount() const;

    static std::optional<TReadReplicasSettings> FromProto(const Ydb::Table::ReadReplicasSettings& proto);
    void SerializeTo(Ydb::Table::ReadReplicasSettings& proto) const;

private:
    EMode Mode_;
    uint64_t ReadReplicasCount_;
};

/**
 * The parameters for the detailed metrics for the given table.
 */
class TMetricsSettings {
public:
    /**
     * The level at which metrics are aggregated and reported.
     */
    enum class EMetricsLevel {
        /**
         * The metrics level is not specified.
         */
        Unspecified = 0,

        /**
         * All metrics are disabled.
         */
        Disabled = 1,

        /**
         * Metrics are aggregated and reported for the entire database.
         */
        Database = 2,

        /**
         * Metrics are aggregated and reported for individual tables.
         */
        Table = 3,

        /**
         * Metrics are aggregated and reported for individual partitions.
         */
        Partition = 4,
    };

    explicit TMetricsSettings(EMetricsLevel metricsLevel);

    /**
     * Return the configured metrics level.
     *
     * @return The metrics level
     */
    EMetricsLevel GetMetricsLevel() const;

    /**
     * Read the metrics configuration from the corresponding protobuf message.
     *
     * @param[in] proto The message to read from
     *
     * @return The corresponding metrics configuration
     */
    static std::optional<TMetricsSettings> FromProto(const Ydb::Table::MetricsSettings& proto);

    /**
     * Read the metrics configuration to the corresponding protobuf message.
     *
     * @param[in,out] proto The message to write to
     */
    void SerializeTo(Ydb::Table::MetricsSettings& proto) const;

private:
    EMetricsLevel MetricsLevel_;
};

struct TGlobalIndexSettings {
    static constexpr const int VectorKMeansTreeLevelTablePosition = 0;
    static constexpr const int VectorKMeansTreePostingTablePosition = 1;
    static constexpr const int VectorKMeansTreePrefixTablePosition = 2;
    static constexpr const int FulltextRelevanceDictTablePosition = 0;
    static constexpr const int FulltextRelevanceDocsTablePosition = 1;
    static constexpr const int FulltextRelevanceStatsTablePosition = 2;
    static constexpr const int FulltextRelevancePostingTablePosition = 3;

    using TUniformOrExplicitPartitions = std::variant<std::monostate, uint64_t, TExplicitPartitions>;

    TPartitioningSettings PartitioningSettings;
    TUniformOrExplicitPartitions Partitions;
    std::optional<TReadReplicasSettings> ReadReplicasSettings;
    std::optional<TMetricsSettings> MetricsSettings;

    static TGlobalIndexSettings FromProto(const Ydb::Table::GlobalIndexSettings& proto);

    void SerializeTo(Ydb::Table::GlobalIndexSettings& proto) const;
};

struct TVectorIndexSettings {
public:
    static constexpr uint64_t DefaultMinRows = 10000;
    static constexpr uint32_t DefaultM = 16;
    static constexpr uint32_t DefaultEfConstruction = 200;
    static constexpr uint64_t DefaultDeltaRows = 10000;

    enum class EMetric {
        Unspecified = 0,
        InnerProduct,
        CosineSimilarity,
        CosineDistance,
        Manhattan,
        Euclidean,
    };

    enum class EVectorType {
        Unspecified = 0,
        Float,
        Uint8,
        Int8,
        Bit,
        Float16,
        BFloat16,
        Float8E4M3, // E4M3FN
        Float8E5M2,
        Uint4 = 9, // Packed unsigned 4-bit coordinates [0, 15].
        Int4 = 10, // Packed signed 4-bit coordinates [-8, 7].
    };

    EMetric Metric = EMetric::Unspecified;
    EVectorType VectorType = EVectorType::Unspecified;
    uint32_t VectorDimension = 0;
    uint64_t MinRows = DefaultMinRows;
    uint32_t M = DefaultM;
    uint32_t EfConstruction = DefaultEfConstruction;
    // Rebuild after more than this many distinct rows change since the graph snapshot.
    uint64_t DeltaRows = DefaultDeltaRows;

    static TVectorIndexSettings FromProto(const Ydb::Table::VectorIndexSettings& proto);

    void SerializeTo(Ydb::Table::VectorIndexSettings& settings) const;

    void Out(IOutputStream &o) const;
};

struct TKMeansTreeSettings {
public:
    enum class EMetric {
        Unspecified = 0,
        InnerProduct,
        CosineSimilarity,
        CosineDistance,
        Manhattan,
        Euclidean,
    };

    enum class EVectorType {
        Unspecified = 0,
        Float,
        Uint8,
        Int8,
        Bit,
        Float16,
        BFloat16,
        Float8E4M3, // E4M3FN
        Float8E5M2,
        Uint4 = 9, // Packed unsigned 4-bit coordinates [0, 15].
        Int4 = 10, // Packed signed 4-bit coordinates [-8, 7].
    };

    TVectorIndexSettings Settings;
    uint32_t Clusters = 0;
    uint32_t Levels = 0;
    uint32_t OverlapClusters = 0;
    double OverlapRatio = 0;

    // Maintain the index on table writes. Enabled when unset.
    // When false, rebuild the index to reflect table changes.
    std::optional<bool> AutoUpdate = std::nullopt;

    static TKMeansTreeSettings FromProto(const Ydb::Table::KMeansTreeSettings& proto);

    void SerializeTo(Ydb::Table::KMeansTreeSettings& settings) const;

    void Out(IOutputStream &o) const;
};

struct THnswIndexSettings {
    TKMeansTreeSettings VectorSettings;
    std::vector<std::string> DataColumns;
    TGlobalIndexSettings LevelTableSettings;
    TGlobalIndexSettings PostingTableSettings;
    // Used only by CreatePrefixedHnswIndex.
    TGlobalIndexSettings PrefixTableSettings;
};

struct TFulltextIndexSettings {
public:
    enum class ETokenizer {
        Unspecified = 0,
        Whitespace,
        Standard,
        Keyword,
        Alphanumeric,
    };

    struct TAnalyzers {
        std::optional<ETokenizer> Tokenizer;
        std::optional<std::string> Language;
        std::optional<bool> UseFilterLowercase;
        std::optional<bool> UseFilterStopwords;
        std::optional<bool> UseFilterNgram;
        std::optional<bool> UseFilterEdgeNgram;
        std::optional<int32_t> FilterNgramMinLength;
        std::optional<int32_t> FilterNgramMaxLength;
        std::optional<bool> UseFilterLength;
        std::optional<int32_t> FilterLengthMin;
        std::optional<int32_t> FilterLengthMax;
        std::optional<bool> UseFilterSnowball;
        std::optional<bool> UseFilterSuperLemmer;

        static TAnalyzers Standard();
        static TAnalyzers Snowball(std::string language);
        static TAnalyzers SuperLemmer(std::string language);
        static TAnalyzers Keyword();
    };

    struct TColumnAnalyzers {
        std::optional<std::string> Column;
        std::optional<TAnalyzers> Analyzers;
    };

    std::vector<TColumnAnalyzers> Columns;

    static TFulltextIndexSettings FromProto(const Ydb::Table::FulltextIndexSettings& proto);

    void SerializeTo(Ydb::Table::FulltextIndexSettings& settings) const;

    void Out(IOutputStream& o) const;
};

//! Represents index description
// If FalsePositiveProbability is left unset, the server applies its built-in default of 0.1.
struct TLocalBloomFilterSettings {
    std::optional<double> FalsePositiveProbability;

    static TLocalBloomFilterSettings FromProto(const Ydb::Table::LocalBloomFilterIndex& proto);
    void SerializeTo(Ydb::Table::LocalBloomFilterIndex& proto) const;
};

// All fields are optional. If a field is left unset, the server applies its built-in
// default: NgramSize = 3, CaseSensitive = true, FalsePositiveProbability = 0.1.
struct TLocalBloomNgramFilterSettings {
    std::optional<uint32_t> NgramSize;
    std::optional<bool> CaseSensitive;
    std::optional<double> FalsePositiveProbability;

    static TLocalBloomNgramFilterSettings FromProto(const Ydb::Table::LocalBloomNgramFilterIndex& proto);
    void SerializeTo(Ydb::Table::LocalBloomNgramFilterIndex& proto) const;
};

class TIndexDescription {
    friend class NYdb::TProtoAccessor;

public:
    TIndexDescription(
        const std::string& name,
        EIndexType type,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const std::vector<TGlobalIndexSettings>& globalIndexSettings = {},
        const std::variant<std::monostate, TKMeansTreeSettings, TFulltextIndexSettings, TLocalBloomFilterSettings, TLocalBloomNgramFilterSettings>& specializedIndexSettings = {}
    );

    TIndexDescription(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const std::vector<TGlobalIndexSettings>& globalIndexSettings = {}
    );

    const std::string& GetIndexName() const;
    EIndexType GetIndexType() const;
    const std::vector<std::string>& GetIndexColumns() const;
    const std::vector<std::string>& GetDataColumns() const;
    const std::variant<std::monostate, TKMeansTreeSettings, TFulltextIndexSettings, TLocalBloomFilterSettings, TLocalBloomNgramFilterSettings>& GetIndexSettings() const;
    uint64_t GetSizeBytes() const;
    void SetParallel(uint32_t parallel);

    static TIndexDescription CreateGlobalIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    static TIndexDescription CreateGlobalAsyncIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    static TIndexDescription CreateGlobalUniqueIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    static TIndexDescription CreateVectorIndex(
        const std::string& name,
        const std::string& vectorColumn,
        const TKMeansTreeSettings& specializedIndexSettings,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& levelTableSettings = {},
        const TGlobalIndexSettings& postingTableSettings = {}
    );

    static TIndexDescription CreatePrefixedVectorIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const TKMeansTreeSettings& specializedIndexSettings,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& levelTableSettings = {},
        const TGlobalIndexSettings& postingTableSettings = {},
        const TGlobalIndexSettings& prefixTableSettings = {}
    );

    static TIndexDescription CreateHnswIndex(
        const std::string& name,
        const std::string& vectorColumn,
        const THnswIndexSettings& settings
    );

    static TIndexDescription CreatePrefixedHnswIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const THnswIndexSettings& settings
    );

    static TIndexDescription CreateFulltextPlainIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const TFulltextIndexSettings& specializedIndexSettings,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    static TIndexDescription CreateFulltextRelevanceIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const TFulltextIndexSettings& specializedIndexSettings,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& postingTableSettings = {},
        const TGlobalIndexSettings& dictTableSettings = {},
        const TGlobalIndexSettings& docsTableSettings = {},
        const TGlobalIndexSettings& statsTableSettings = {}
    );

    void SerializeTo(Ydb::Table::TableIndex& proto) const;
    std::string ToString() const;
    void Out(IOutputStream& o) const;

private:
    explicit TIndexDescription(const Ydb::Table::TableIndex& tableIndex);
    explicit TIndexDescription(const Ydb::Table::TableIndexDescription& tableIndexDesc);

    template <typename TProto>
    static TIndexDescription FromProto(const TProto& proto);

private:
    std::string IndexName_;
    EIndexType IndexType_;
    std::vector<std::string> IndexColumns_;
    std::vector<std::string> DataColumns_;
    std::vector<TGlobalIndexSettings> GlobalIndexSettings_;
    std::variant<std::monostate, TKMeansTreeSettings, TFulltextIndexSettings, TLocalBloomFilterSettings, TLocalBloomNgramFilterSettings> SpecializedIndexSettings_;
    uint64_t SizeBytes_ = 0;
    uint32_t Parallel_ = 0;
};

struct TRenameIndex {
    std::string SourceName_;
    std::string DestinationName_;
    bool ReplaceDestination_ = false;
};

bool operator==(const TIndexDescription& lhs, const TIndexDescription& rhs);
bool operator!=(const TIndexDescription& lhs, const TIndexDescription& rhs);

class TBuildIndexOperation : public TOperation {
public:
    using TOperation::TOperation;
    TBuildIndexOperation(TStatus&& status, Ydb::Operations::Operation&& operation);

    struct TMetadata {
        EBuildIndexState State = EBuildIndexState::Unspecified;
        float Progress = 0;
        std::string Path;
        std::optional<TIndexDescription> Desctiption;
    };

    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

class TCompact {
public:
    TCompact(bool cascade, uint32_t maxShardsInFlight);
    TCompact();

    void SerializeTo(Ydb::Table::CompactItem& proto) const;
private:
    bool Cascade_;
    uint32_t MaxShardsInFlight_;
};

class TCompactionOperation : public TOperation {
public:
    using TOperation::TOperation;
    TCompactionOperation(TStatus&& status, Ydb::Operations::Operation&& operation);

    struct TMetadata {
        ECompactState State = ECompactState::Unspecified;
        float Progress = 0;
        std::string Path;
        bool Cascade = false;
        uint32_t MaxInFlight = 0;
        uint32_t Total = 0;
        uint32_t Done = 0;
    };

    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

class TAnalyzeOperation : public TOperation {
public:
    using TOperation::TOperation;
    TAnalyzeOperation(TStatus&& status, Ydb::Operations::Operation&& operation);

    struct TMetadata {
        EAnalyzeState State = EAnalyzeState::Unspecified;
        float Progress = 0;
        std::vector<std::string> Paths;           // All paths covered by this analyze.
        std::vector<std::string> InProgressPaths; // Subset of Paths currently being traversed
        std::vector<std::string> DonePaths;       // Subset of Paths whose analysis completed
    };

    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

class TSetNotNullOperation : public TOperation {
public:
    using TOperation::TOperation;
    TSetNotNullOperation(TStatus&& status, Ydb::Operations::Operation&& operation);

    struct TMetadata {
        ESetNotNullState State = ESetNotNullState::Unspecified;
        float Progress = 0;
        std::string Path;
        std::vector<std::string> Columns;
    };

    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

////////////////////////////////////////////////////////////////////////////////

struct TChangefeedCompressionNone {
    friend bool operator==(const TChangefeedCompressionNone&, const TChangefeedCompressionNone&) {
        return true;
    }
};

struct TChangefeedCompressionZstd {
    explicit TChangefeedCompressionZstd(std::optional<int32_t> level = std::nullopt)
        : Level(level)
    {}

    friend bool operator==(const TChangefeedCompressionZstd& lhs, const TChangefeedCompressionZstd& rhs) {
        return lhs.Level == rhs.Level;
    }

    std::optional<int32_t> Level;
};

using TChangefeedCompression = std::variant<
    TChangefeedCompressionNone,
    TChangefeedCompressionZstd
>;

//! Represents changefeed description
class TChangefeedDescription {
    friend class NYdb::TProtoAccessor;
    friend bool operator==(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs);

public:
    class TInitialScanProgress {
    public:
        TInitialScanProgress();
        explicit TInitialScanProgress(uint32_t total, uint32_t completed);

        TInitialScanProgress& operator+=(const TInitialScanProgress& other);

        uint32_t GetPartsTotal() const;
        uint32_t GetPartsCompleted() const;
        float GetProgress() const; // percentage

    private:
        uint32_t PartsTotal;
        uint32_t PartsCompleted;
    };

public:
    TChangefeedDescription(const std::string& name, EChangefeedMode mode, EChangefeedFormat format);

    // Enable virtual timestamps
    TChangefeedDescription& WithVirtualTimestamps();
    // Enable schema changes
    TChangefeedDescription& WithSchemaChanges();
    // Enable resolved timestamps
    TChangefeedDescription& WithResolvedTimestamps(const TDuration& interval);
    // Customise retention period of underlying topic (24h by default).
    TChangefeedDescription& WithRetentionPeriod(const TDuration& value);
    // Initial scan will output the current state of the table first
    TChangefeedDescription& WithInitialScan();
    // Enable UserSIDs
    TChangefeedDescription& WithUserSIDs();
    // Enable TraceIds
    TChangefeedDescription& WithTraceIds();
    // Attributes
    TChangefeedDescription& AddAttribute(const std::string& key, const std::string& value);
    TChangefeedDescription& SetAttributes(const std::unordered_map<std::string, std::string>& attrs);
    TChangefeedDescription& SetAttributes(std::unordered_map<std::string, std::string>&& attrs);
    // Value that will be emitted in the `awsRegion` field of the record in DynamoDBStreamsJson format
    TChangefeedDescription& WithAwsRegion(const std::string& value);
    // Compress change records. Resolved timestamp messages remain uncompressed.
    // ZSTD uses level 3 when level is not specified.
    TChangefeedDescription& WithCompression(TChangefeedCompression compression);

    const std::string& GetName() const;
    EChangefeedMode GetMode() const;
    EChangefeedFormat GetFormat() const;
    EChangefeedState GetState() const;
    bool GetVirtualTimestamps() const;
    bool GetSchemaChanges() const;
    const std::optional<TDuration>& GetResolvedTimestamps() const;
    bool GetInitialScan() const;
    bool GetUserSIDs() const;
    bool GetTraceIds() const;
    const std::unordered_map<std::string, std::string>& GetAttributes() const;
    const std::string& GetAwsRegion() const;
    const TChangefeedCompression& GetCompression() const;
    const std::optional<TInitialScanProgress>& GetInitialScanProgress() const;

    void SerializeTo(Ydb::Table::Changefeed& proto) const;
    void SerializeTo(Ydb::Table::ChangefeedDescription& proto) const;
    std::string ToString() const;
    void Out(IOutputStream& o) const;

    template <typename TProto>
    void SerializeCommonFields(TProto& proto) const;

private:
    explicit TChangefeedDescription(const Ydb::Table::Changefeed& proto);
    explicit TChangefeedDescription(const Ydb::Table::ChangefeedDescription& proto);

    template <typename TProto>
    static TChangefeedDescription FromProto(const TProto& proto);

private:
    std::string Name_;
    EChangefeedMode Mode_;
    EChangefeedFormat Format_;
    EChangefeedState State_ = EChangefeedState::Unknown;
    bool VirtualTimestamps_ = false;
    bool SchemaChanges_ = false;
    std::optional<TDuration> ResolvedTimestamps_;
    std::optional<TDuration> RetentionPeriod_;
    bool InitialScan_ = false;
    bool UserSIDs_ = false;
    bool TraceIds_ = false;
    std::unordered_map<std::string, std::string> Attributes_;
    std::string AwsRegion_;
    TChangefeedCompression Compression_ = TChangefeedCompressionNone{};
    bool CompressionCodecValid_ = true;
    std::optional<TInitialScanProgress> InitialScanProgress_;
};

bool operator==(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs);
bool operator!=(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs);

////////////////////////////////////////////////////////////////////////////////

struct TPartitionStats {
    uint64_t Rows = 0;
    uint64_t Size = 0;
    uint32_t LeaderNodeId = 0;
};

class TDateTypeColumnModeSettings {
public:
    explicit TDateTypeColumnModeSettings(const std::string& columnName, const TDuration& applyAfter);
    void SerializeTo(Ydb::Table::DateTypeColumnModeSettings& proto) const;

    const std::string& GetColumnName() const;
    const TDuration& GetExpireAfter() const;

private:
    std::string ColumnName_;
    TDuration ApplyAfter_;
};

class TValueSinceUnixEpochModeSettings {
public:
    enum class EUnit {
        Seconds,
        MilliSeconds,
        MicroSeconds,
        NanoSeconds,

        Unknown = std::numeric_limits<int>::max()
    };

public:
    explicit TValueSinceUnixEpochModeSettings(const std::string& columnName, EUnit columnUnit, const TDuration& applyAfter);
    void SerializeTo(Ydb::Table::ValueSinceUnixEpochModeSettings& proto) const;

    const std::string& GetColumnName() const;
    EUnit GetColumnUnit() const;
    const TDuration& GetExpireAfter() const;

    static void Out(IOutputStream& o, EUnit unit);
    static std::string ToString(EUnit unit);
    static EUnit UnitFromString(const std::string& value);

private:
    std::string ColumnName_;
    EUnit ColumnUnit_;
    TDuration ApplyAfter_;
};

class TTtlDeleteAction {};
class TTtlEvictToExternalStorageAction {
public:
    TTtlEvictToExternalStorageAction(const std::string& storageName);
    TTtlEvictToExternalStorageAction(const std::string& storageName, const std::optional<std::string>& objectKeyPrefix);
    void SerializeTo(Ydb::Table::EvictionToExternalStorageSettings& proto) const;

    std::string GetStorage() const;
    const std::optional<std::string>& GetObjectKeyPrefix() const;

private:
    std::string Storage_;
    std::optional<std::string> ObjectKeyPrefix_;
};

class TTtlTierSettings {
public:
    using TExpression = std::variant<
        TDateTypeColumnModeSettings,
        TValueSinceUnixEpochModeSettings
    >;

    using TAction = std::variant<
        TTtlDeleteAction,
        TTtlEvictToExternalStorageAction
    >;

public:
    explicit TTtlTierSettings(const TExpression& expression, const TAction& action);

    static std::optional<TTtlTierSettings> FromProto(const Ydb::Table::TtlTier& tier);
    void SerializeTo(Ydb::Table::TtlTier& proto) const;

    const TExpression& GetExpression() const;
    const TAction& GetAction() const;

private:
    TExpression Expression_;
    TAction Action_;
};

//! Represents ttl settings
class TTtlSettings {
private:
    using TMode = std::variant<
        TDateTypeColumnModeSettings,
        TValueSinceUnixEpochModeSettings
    >;

public:
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

    enum class EMode {
        DateTypeColumn = 0,
        ValueSinceUnixEpoch = 1,
    };

    explicit TTtlSettings(const std::vector<TTtlTierSettings>& tiers);

    explicit TTtlSettings(const std::string& columnName, const TDuration& expireAfter);
    const TDateTypeColumnModeSettings& GetDateTypeColumn() const;
    explicit TTtlSettings(const Ydb::Table::DateTypeColumnModeSettings& mode, uint32_t runIntervalSeconds);

    explicit TTtlSettings(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter);
    const TValueSinceUnixEpochModeSettings& GetValueSinceUnixEpoch() const;
    explicit TTtlSettings(const Ydb::Table::ValueSinceUnixEpochModeSettings& mode, uint32_t runIntervalSeconds);

    static std::optional<TTtlSettings> FromProto(const Ydb::Table::TtlSettings& proto);
    void SerializeTo(Ydb::Table::TtlSettings& proto) const;
    EMode GetMode() const;

    TTtlSettings& SetRunInterval(const TDuration& value);
    const TDuration& GetRunInterval() const;

    const std::vector<TTtlTierSettings>& GetTiers() const;

private:
    std::vector<TTtlTierSettings> Tiers_;
    TDuration RunInterval_ = TDuration::Zero();
};

class TAlterTtlSettings {
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

    TAlterTtlSettings() = default;

    template <typename... Args>
    explicit TAlterTtlSettings(Args&&... args)
        : Action_(TTtlSettings(std::forward<Args>(args)...))
    {}

public:
    enum class EAction {
        Drop = 0,
        Set = 1,
    };

    static TAlterTtlSettings Drop() {
        return TAlterTtlSettings();
    }

    template <typename... Args>
    static TAlterTtlSettings Set(Args&&... args) {
        return TAlterTtlSettings(std::forward<Args>(args)...);
    }

    EAction GetAction() const;
    const TTtlSettings& GetTtlSettings() const;

private:
    std::variant<
        std::monostate, // EAction::Drop
        TTtlSettings // EAction::Set
    > Action_;
};

/**
 * The holder for the detailed metrics configuration for the ALTER TABLE request.
 */
class TAlterMetricsSettings {
private:
    /**
     * The constructor, which configures the ALTER TABLE request to remove
     * the current metrics configuration.
     */
    TAlterMetricsSettings() = default;

    /**
     * The constructor, which configures the ALTER TABLE request to use
     * the given metrics configuration.
     *
     * @tparam Args The types of arguments for the TMetricsSettings constructor
     *
     * @param[in] args The arguments for the TMetricsSettings constructor
     */
    template <typename... Args>
    explicit TAlterMetricsSettings(Args&&... args)
        : Action_(TMetricsSettings(std::forward<Args>(args)...))
    {}

public:
    /**
     * The type of the action for the metrics configuration in the ALTER TABLE request.
     */
    enum class EAction {
        /**
         * Remove the current metrics configuration.
         */
        Drop = 0,

        /**
         * Set the metrics configuration to the given values.
         */
        Set = 1,
    };

    /**
     * Configure the ALTER TABLE request to remove the current metrics configuration.
     *
     * @return The metrics configuration holder for the EAction::Drop action
     */
    static TAlterMetricsSettings Drop() {
        return TAlterMetricsSettings();
    }

    /**
     * Configure the ALTER TABLE request to update the current metrics configuration.
     *
     * @tparam Args The types of arguments for the TMetricsSettings constructor
     *
     * @param[in] args The arguments for the TMetricsSettings constructor
     *
     * @return The metrics configuration holder for the EAction::Set action
     */
    template <typename... Args>
    static TAlterMetricsSettings Set(Args&&... args) {
        return TAlterMetricsSettings(std::forward<Args>(args)...);
    }

    /**
     * Return the action for the metrics configuration (drop or set).
     *
     * @return The action for the metrics configuration
     */
    EAction GetAction() const {
        return static_cast<EAction>(Action_.index());
    }

    /**
     * Return the current metrics configuration.
     *
     * @return The current metrics configuration
     */
    const TMetricsSettings& GetMetricsSettings() const {
        return std::get<TMetricsSettings>(Action_);
    }

private:
    /**
     * The holder for the current metrics configuration.
     *
     * @note If the first variant is set, the metrics configuration will be removed.
     *       If the second variant is set, the metrics configuration will be set
     *       to the given values.
     */
    std::variant<std::monostate, TMetricsSettings> Action_;
};

//! Represents table storage settings
class TStorageSettings {
public:
    TStorageSettings();
    explicit TStorageSettings(const Ydb::Table::StorageSettings& proto);

    const Ydb::Table::StorageSettings& GetProto() const;

    std::optional<std::string> GetTabletCommitLog0() const;
    std::optional<std::string> GetTabletCommitLog1() const;
    std::optional<std::string> GetExternal() const;
    std::optional<bool> GetStoreExternalBlobs() const;
    std::optional<std::uint32_t> GetExternalDataChannelsCount() const;

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

//! Represents column family description
class TColumnFamilyDescription {
public:
    explicit TColumnFamilyDescription(const Ydb::Table::ColumnFamily& desc);

    const Ydb::Table::ColumnFamily& GetProto() const;

    const std::string& GetName() const;
    std::optional<std::string> GetData() const;
    std::optional<EColumnFamilyCompression> GetCompression() const;
    std::optional<std::int32_t> GetCompressionLevel() const;
    std::optional<EColumnFamilyCacheMode> GetCacheMode() const;
    std::optional<bool> GetKeepInMemory() const;

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

enum class EStoreType {
    Row = 0,
    Column = 1
};

enum class EMultiColumnStatisticsType {
    Unknown = 0,
    CountMinSketch = 1,
    EqHeightHistogram = 2,
};

//! Represents multi-column table statistics description
class TMultiColumnStatisticsDescription {
    friend class NYdb::TProtoAccessor;

public:
    TMultiColumnStatisticsDescription(
        const std::string& name,
        const std::vector<std::string>& columns,
        const std::vector<EMultiColumnStatisticsType>& types
    );

    const std::string& GetName() const;
    const std::vector<std::string>& GetColumns() const;
    const std::vector<EMultiColumnStatisticsType>& GetTypes() const;

    void SerializeTo(Ydb::Table::TableMultiColumnStatistics& proto) const;

private:
    explicit TMultiColumnStatisticsDescription(const Ydb::Table::TableMultiColumnStatistics& proto);
    explicit TMultiColumnStatisticsDescription(const Ydb::Table::TableMultiColumnStatisticsDescription& proto);

    template <typename TProto>
    static TMultiColumnStatisticsDescription FromProto(const TProto& proto);

private:
    std::string Name_;
    std::vector<std::string> Columns_;
    std::vector<EMultiColumnStatisticsType> Types_;
};

bool operator==(const TMultiColumnStatisticsDescription& lhs, const TMultiColumnStatisticsDescription& rhs);
bool operator!=(const TMultiColumnStatisticsDescription& lhs, const TMultiColumnStatisticsDescription& rhs);

//! Represents table description
class TTableDescription {
    friend class TTableBuilder;
    friend class NYdb::TProtoAccessor;

    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

public:
    TTableDescription(Ydb::Table::DescribeTableResult&& desc, const TDescribeTableSettings& describeSettings);

    const std::vector<std::string>& GetPrimaryKeyColumns() const;
    //! @deprecated Use GetTableColumns() to retrieve column definitions.
    std::vector<TColumn> GetColumns() const;
    std::vector<TTableColumn> GetTableColumns() const;
    std::vector<TIndexDescription> GetIndexDescriptions() const;
    std::vector<TMultiColumnStatisticsDescription> GetMultiColumnStatisticsDescriptions() const;
    std::vector<TChangefeedDescription> GetChangefeedDescriptions() const;
    std::optional<TTtlSettings> GetTtlSettings() const;
    //! @deprecated Use GetTtlSettings() to retrieve TTL and tiering settings.
    std::optional<std::string> GetTiering() const;
    EStoreType GetStoreType() const;

    //! @deprecated Use TDescribeTableResult::GetEntry() to retrieve the table owner.
    const std::string& GetOwner() const;
    const std::vector<NScheme::TPermissions>& GetPermissions() const;
    const std::vector<NScheme::TPermissions>& GetEffectivePermissions() const;
    bool GetInterruptInheritance() const;

    const std::vector<TKeyRange>& GetKeyRanges() const;

    // Folow options related to table statistics
    // flag WithTableStatistics must be set

    // Number of partition
    uint64_t GetPartitionsCount() const;
    // Approximate number of rows
    uint64_t GetTableRows() const;
    // Approximate size of table (bytes)
    uint64_t GetTableSize() const;
    // Timestamp of last modification
    TInstant GetModificationTime() const;
    // Timestamp of table creation
    TInstant GetCreationTime() const;

    // Returns partition statistics for table
    // flag WithTableStatistics and WithPartitionStatistics must be set
    const std::vector<TPartitionStats>& GetPartitionStats() const;

    // Returns storage settings of the table
    const TStorageSettings& GetStorageSettings() const;

    // Returns column families of the table
    const std::vector<TColumnFamilyDescription>& GetColumnFamilies() const;

    // Attributes
    const std::unordered_map<std::string, std::string>& GetAttributes() const;

    // Returns partitioning settings of the table
    const TPartitioningSettings& GetPartitioningSettings() const;

    // Bloom filter by key
    std::optional<bool> GetKeyBloomFilter() const;

    // Returns read replicas settings of the table
    std::optional<TReadReplicasSettings> GetReadReplicasSettings() const;

    /**
     * Return the metrics configuration for the given table.
     *
     * @return The metrics configuration
     */
    std::optional<TMetricsSettings> GetMetricsSettings() const;

    // Fills CreateTableRequest proto from this description
    void SerializeTo(Ydb::Table::CreateTableRequest& request) const;

private:
    TTableDescription();
    explicit TTableDescription(const Ydb::Table::CreateTableRequest& request);

    void AddColumn(const std::string& name, const Ydb::Type& type, const std::string& family, std::optional<bool> notNull, std::optional<TSequenceDescription> sequenceDescription);
    void SetPrimaryKeyColumns(const std::vector<std::string>& primaryKeyColumns);

    // common
    void AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns);
    void AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    void AddSecondaryIndex(const TIndexDescription& indexDescription);
    // sync
    void AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    void AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    // async
    void AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    void AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    // unique
    void AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    void AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    // vector KMeansTree
    void AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings);
    void AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings);
    void AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings);
    void AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings);
    // fulltext
    void AddFulltextIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings);
    void AddFulltextIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings);
    // json
    void AddJsonIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    void AddJsonIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);

    // default
    void AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    void AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);

    // multi-column statistics
    void AddMultiColumnStatistics(const TMultiColumnStatisticsDescription& statisticsDescription);

    void SetTtlSettings(TTtlSettings&& settings);
    void SetTtlSettings(const TTtlSettings& settings);

    void SetStorageSettings(const TStorageSettings& settings);
    void AddColumnFamily(const TColumnFamilyDescription& desc);
    void AddAttribute(const std::string& key, const std::string& value);
    void SetAttributes(const std::unordered_map<std::string, std::string>& attrs);
    void SetAttributes(std::unordered_map<std::string, std::string>&& attrs);
    void SetCompactionPolicy(const std::string& name);
    void SetUniformPartitions(uint64_t partitionsCount);
    void SetPartitionAtKeys(const TExplicitPartitions& keys);
    void SetPartitioningSettings(const TPartitioningSettings& settings);
    void SetKeyBloomFilter(bool enabled);
    void SetReadReplicasSettings(TReadReplicasSettings::EMode mode, uint64_t readReplicasCount);

    /**
     * Set the metrics configuration for the given table.
     *
     * @param[in] metricsLevel The metrics level
     */
    void SetMetricsSettings(TMetricsSettings::EMetricsLevel metricsLevel);

    void SetStoreType(EStoreType type);
    const Ydb::Table::DescribeTableResult& GetProto() const;

    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

class TStorageSettingsBuilder {
public:
    TStorageSettingsBuilder();
    ~TStorageSettingsBuilder();

    TStorageSettingsBuilder& SetTabletCommitLog0(const std::string& media);
    TStorageSettingsBuilder& SetTabletCommitLog1(const std::string& media);
    TStorageSettingsBuilder& SetExternal(const std::string& media);
    TStorageSettingsBuilder& SetStoreExternalBlobs(bool enabled);
    TStorageSettingsBuilder& SetExternalDataChannelsCount(uint32_t count);

    TStorageSettings Build() const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

class TPartitioningSettingsBuilder {
public:
    TPartitioningSettingsBuilder();
    ~TPartitioningSettingsBuilder();

    TPartitioningSettingsBuilder& SetPartitioningBySize(bool enabled);
    TPartitioningSettingsBuilder& SetPartitioningByLoad(bool enabled);
    TPartitioningSettingsBuilder& SetPartitionSizeMb(uint64_t sizeMb);
    TPartitioningSettingsBuilder& SetMinPartitionsCount(uint64_t count);
    TPartitioningSettingsBuilder& SetMaxPartitionsCount(uint64_t count);

    TPartitioningSettings Build() const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

class TColumnFamilyBuilder {
public:
    explicit TColumnFamilyBuilder(const std::string& name);
    ~TColumnFamilyBuilder();

    TColumnFamilyBuilder& SetData(const std::string& media);
    TColumnFamilyBuilder& SetCompression(EColumnFamilyCompression compression);
    TColumnFamilyBuilder& SetCompressionLevel(std::int32_t level);
    TColumnFamilyBuilder& SetCacheMode(EColumnFamilyCacheMode cacheMode);
    TColumnFamilyBuilder& SetKeepInMemory(bool enabled);

    TColumnFamilyDescription Build() const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

class TTableStorageSettingsBuilder {
public:
    explicit TTableStorageSettingsBuilder(TTableBuilder& parent)
        : Parent_(parent)
    { }

    TTableStorageSettingsBuilder& SetTabletCommitLog0(const std::string& media) {
        Builder_.SetTabletCommitLog0(media);
        return *this;
    }

    TTableStorageSettingsBuilder& SetTabletCommitLog1(const std::string& media) {
        Builder_.SetTabletCommitLog1(media);
        return *this;
    }

    TTableStorageSettingsBuilder& SetExternal(const std::string& media) {
        Builder_.SetExternal(media);
        return *this;
    }

    TTableStorageSettingsBuilder& SetStoreExternalBlobs(bool enabled) {
        Builder_.SetStoreExternalBlobs(enabled);
        return *this;
    }

    TTableStorageSettingsBuilder& SetExternalDataChannelsCount(uint32_t count) {
        Builder_.SetExternalDataChannelsCount(count);
        return *this;
    }

    TTableBuilder& EndStorageSettings();

private:
    TTableBuilder& Parent_;
    TStorageSettingsBuilder Builder_;
};

class TTableColumnFamilyBuilder {
public:
    TTableColumnFamilyBuilder(TTableBuilder& parent, const std::string& name)
        : Parent_(parent)
        , Builder_(name)
    { }

    TTableColumnFamilyBuilder& SetData(const std::string& media) {
        Builder_.SetData(media);
        return *this;
    }

    TTableColumnFamilyBuilder& SetCompression(EColumnFamilyCompression compression) {
        Builder_.SetCompression(compression);
        return *this;
    }

    TTableColumnFamilyBuilder& SetCompressionLevel(std::int32_t level) {
        Builder_.SetCompressionLevel(level);
        return *this;
    }

    TTableColumnFamilyBuilder& SetCacheMode(EColumnFamilyCacheMode cacheMode) {
        Builder_.SetCacheMode(cacheMode);
        return *this;
    }

    TTableColumnFamilyBuilder& SetKeepInMemory(bool enabled) {
        Builder_.SetKeepInMemory(enabled);
        return *this;
    }

    TTableBuilder& EndColumnFamily();

private:
    TTableBuilder& Parent_;
    TColumnFamilyBuilder Builder_;
};

class TTablePartitioningSettingsBuilder {
public:
    explicit TTablePartitioningSettingsBuilder(TTableBuilder& parent)
        : Parent_(parent)
    { }

    TTablePartitioningSettingsBuilder& SetPartitioningBySize(bool enabled) {
        Builder_.SetPartitioningBySize(enabled);
        return *this;
    }

    TTablePartitioningSettingsBuilder& SetPartitioningByLoad(bool enabled) {
        Builder_.SetPartitioningByLoad(enabled);
        return *this;
    }

    TTablePartitioningSettingsBuilder& SetPartitionSizeMb(uint64_t sizeMb) {
        Builder_.SetPartitionSizeMb(sizeMb);
        return *this;
    }

    TTablePartitioningSettingsBuilder& SetMinPartitionsCount(uint64_t count) {
        Builder_.SetMinPartitionsCount(count);
        return *this;
    }

    TTablePartitioningSettingsBuilder& SetMaxPartitionsCount(uint64_t count) {
        Builder_.SetMaxPartitionsCount(count);
        return *this;
    }

    TTableBuilder& EndPartitioningSettings();

private:
    TTableBuilder& Parent_;
    TPartitioningSettingsBuilder Builder_;
};

////////////////////////////////////////////////////////////////////////////////

class TTableBuilder {
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

public:
    TTableBuilder() = default;

    TTableBuilder& SetStoreType(EStoreType type);

    TTableBuilder& AddNullableColumn(const std::string& name, const EPrimitiveType& type, const std::string& family = std::string());
    TTableBuilder& AddNullableColumn(const std::string& name, const TDecimalType& type, const std::string& family = std::string());
    TTableBuilder& AddNullableColumn(const std::string& name, const TPgType& type, const std::string& family = std::string());
    TTableBuilder& AddNonNullableColumn(const std::string& name, const EPrimitiveType& type, const std::string& family = std::string());
    TTableBuilder& AddNonNullableColumn(const std::string& name, const TDecimalType& type, const std::string& family = std::string());
    TTableBuilder& AddNonNullableColumn(const std::string& name, const TPgType& type, const std::string& family = std::string());
    TTableBuilder& SetPrimaryKeyColumns(const std::vector<std::string>& primaryKeyColumns);
    TTableBuilder& SetPrimaryKeyColumn(const std::string& primaryKeyColumn);
    TTableBuilder& AddSerialColumn(const std::string& name, const EPrimitiveType& type, TSequenceDescription sequenceDescription, const std::string& family = std::string());

    // common
    TTableBuilder& AddSecondaryIndex(const TIndexDescription& indexDescription);
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns);
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::string& indexColumn);

    // sync
    TTableBuilder& AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    TTableBuilder& AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    TTableBuilder& AddSyncSecondaryIndex(const std::string& indexName, const std::string& indexColumn);

    // async
    TTableBuilder& AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    TTableBuilder& AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    TTableBuilder& AddAsyncSecondaryIndex(const std::string& indexName, const std::string& indexColumn);

    // unique
    TTableBuilder& AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    TTableBuilder& AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);

    // vector KMeansTree
    TTableBuilder& AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings);
    TTableBuilder& AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings);
    TTableBuilder& AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings);
    TTableBuilder& AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings);

    // fulltext
    TTableBuilder& AddFulltextIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings);
    TTableBuilder& AddFulltextIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings);
    TTableBuilder& AddFulltextRelevanceIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings);
    TTableBuilder& AddFulltextRelevanceIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings);

    // default
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, const std::string& indexColumn);

    // multi-column statistics
    TTableBuilder& AddMultiColumnStatistics(const TMultiColumnStatisticsDescription& statisticsDescription);

    TTableBuilder& SetTtlSettings(TTtlSettings&& settings);
    TTableBuilder& SetTtlSettings(const TTtlSettings& settings);
    TTableBuilder& SetTtlSettings(const std::string& columnName, const TDuration& expireAfter = TDuration::Zero());
    TTableBuilder& SetTtlSettings(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter = TDuration::Zero());

    TTableBuilder& SetStorageSettings(const TStorageSettings& settings);

    TTableBuilder& AddColumnFamily(const TColumnFamilyDescription& desc);

    TTableBuilder& AddAttribute(const std::string& key, const std::string& value);
    TTableBuilder& SetAttributes(const std::unordered_map<std::string, std::string>& attrs);
    TTableBuilder& SetAttributes(std::unordered_map<std::string, std::string>&& attrs);

    TTableBuilder& SetCompactionPolicy(const std::string& name);

    // UniformPartitions and PartitionAtKeys are mutually exclusive
    TTableBuilder& SetUniformPartitions(uint64_t partitionsCount);
    TTableBuilder& SetPartitionAtKeys(const TExplicitPartitions& keys);

    TTableBuilder& SetPartitioningSettings(const TPartitioningSettings& settings);

    TTableBuilder& SetKeyBloomFilter(bool enabled);

    TTableBuilder& SetReadReplicasSettings(TReadReplicasSettings::EMode mode, uint64_t readReplicasCount);

    /**
     * Set the metrics configuration for the given table.
     *
     * @param[in] metricsLevel The metrics level
     *
     * @return The instance of the builder itself
     */
    TTableBuilder& SetMetricsSettings(TMetricsSettings::EMetricsLevel metricsLevel);

    TTableStorageSettingsBuilder BeginStorageSettings() {
        return TTableStorageSettingsBuilder(*this);
    }

    TTableColumnFamilyBuilder BeginColumnFamily(const std::string& name) {
        return TTableColumnFamilyBuilder(*this, name);
    }

    TTablePartitioningSettingsBuilder BeginPartitioningSettings() {
        return TTablePartitioningSettingsBuilder(*this);
    }

    TTableDescription Build();

private:
    TTableDescription TableDescription_;
};

inline TTableBuilder& TTableStorageSettingsBuilder::EndStorageSettings() {
    return Parent_.SetStorageSettings(Builder_.Build());
}

inline TTableBuilder& TTableColumnFamilyBuilder::EndColumnFamily() {
    return Parent_.AddColumnFamily(Builder_.Build());
}

inline TTableBuilder& TTablePartitioningSettingsBuilder::EndPartitioningSettings() {
    return Parent_.SetPartitioningSettings(Builder_.Build());
}

////////////////////////////////////////////////////////////////////////////////

class TCopyItem {
public:
    TCopyItem(const std::string& source, const std::string& destination);

    const std::string& SourcePath() const;
    const std::string& DestinationPath() const;

    TCopyItem& SetOmitIndexes();
    bool OmitIndexes() const;

    void Out(IOutputStream& out) const;

private:
    std::string Source_;
    std::string Destination_;
    bool OmitIndexes_;
};

////////////////////////////////////////////////////////////////////////////////

class TRenameItem {
public:
    TRenameItem(const std::string& source, const std::string& destination);

    const std::string& SourcePath() const;
    const std::string& DestinationPath() const;

    TRenameItem& SetReplaceDestination();
    bool ReplaceDestination() const;
private:
    std::string Source_;
    std::string Destination_;
    bool ReplaceDestination_;
};

////////////////////////////////////////////////////////////////////////////////

class TDescribeExternalDataSourceResult;
class TDescribeExternalTableResult;
class TDescribeSystemViewResult;

using TAsyncCreateSessionResult = NThreading::TFuture<TCreateSessionResult>;
using TAsyncDataQueryResult = NThreading::TFuture<TDataQueryResult>;
using TAsyncPrepareQueryResult = NThreading::TFuture<TPrepareQueryResult>;
using TAsyncExplainDataQueryResult = NThreading::TFuture<TExplainQueryResult>;
using TAsyncDescribeTableResult = NThreading::TFuture<TDescribeTableResult>;
using TAsyncDescribeExternalDataSourceResult = NThreading::TFuture<TDescribeExternalDataSourceResult>;
using TAsyncDescribeExternalTableResult = NThreading::TFuture<TDescribeExternalTableResult>;
using TAsyncDescribeSystemViewResult = NThreading::TFuture<TDescribeSystemViewResult>;
using TAsyncBeginTransactionResult = NThreading::TFuture<TBeginTransactionResult>;
using TAsyncCommitTransactionResult = NThreading::TFuture<TCommitTransactionResult>;
using TAsyncTablePartIterator = NThreading::TFuture<TTablePartIterator>;
using TAsyncKeepAliveResult = NThreading::TFuture<TKeepAliveResult>;
using TAsyncBulkUpsertResult = NThreading::TFuture<TBulkUpsertResult>;
using TAsyncReadRowsResult = NThreading::TFuture<TReadRowsResult>;
using TAsyncScanQueryPartIterator = NThreading::TFuture<TScanQueryPartIterator>;

////////////////////////////////////////////////////////////////////////////////

//! Request settings for creating or acquiring a Table Service session.
struct TCreateSessionSettings : public TOperationRequestSettings<TCreateSessionSettings> {};

using TBackoffSettings = NYdb::NRetry::TBackoffSettings;
using TRetryOperationSettings = NYdb::NRetry::TRetryOperationSettings;

//! Controls session acquisition and idle session maintenance.
struct TSessionPoolSettings {
    using TSelf = TSessionPoolSettings;

    //! Sets the maximum number of sessions callers can hold from the pool.
    FLUENT_SETTING_DEFAULT(uint32_t, MaxActiveSessions, 50);

    //! Sets the retry limit for creating a pooled session after a retryable failure.
    FLUENT_SETTING_DEFAULT(uint32_t, RetryLimit, 5);

    //! Sets how long a pooled session may stay idle before it needs a keep-alive request.
    FLUENT_SETTING_DEFAULT(TDuration, KeepAliveIdleThreshold, TDuration::Minutes(5));

    //! Sets how long a pooled session may stay idle before it is eligible for eviction.
    FLUENT_SETTING_DEFAULT(TDuration, CloseIdleThreshold, TDuration::Minutes(1));

    //! Sets the minimum pool size protected from idle eviction by CloseIdleThreshold.
    FLUENT_SETTING_DEFAULT(uint32_t, MinPoolSize, 10);
};

//! Settings for a Table Service client and its session pool.
struct TClientSettings : public TCommonClientSettingsBase<TClientSettings> {
    using TSelf = TClientSettings;
    using TSessionPoolSettings = TSessionPoolSettings;

    //! Enables the per-session cache that maps query text to prepared query IDs.
    //! The default uses the server-side query cache.
    FLUENT_SETTING_DEFAULT(bool, UseQueryCache, false);

    //! Sets the maximum number of entries in each session's client-side query cache.
    FLUENT_SETTING_DEFAULT(uint32_t, QueryCacheSize, 1000);

    //! Retains the original text in prepared query handles.
    FLUENT_SETTING_DEFAULT(bool, KeepDataQueryText, true);

    //! Sets the session-count coefficient of variation across hosts, as a percentage,
    //! above which the client starts balancing sessions. Zero disables this check.
    FLUENT_SETTING_DEFAULT(uint32_t, MinSessionCV, 20);

    //! Allows requests to migrate between sessions during session balancing.
    FLUENT_SETTING_DEFAULT(bool, AllowRequestMigration, true);

    //! Configures the Table Service session pool.
    FLUENT_SETTING(TSessionPoolSettings, SessionPoolSettings);

    //! Sets the value of the ydb.table.session.pool.name OpenTelemetry tag.
    //! An empty value uses "<database>@<endpoint>".
    FLUENT_SETTING(std::string, PoolName);

    //! Sets the default retry policy for BulkUpsert and ReadRows.
    FLUENT_SETTING_DEFAULT(TRetryOperationSettings, RetrySettings, TRetryOperationSettings());
};

//! Settings for writing a batch of rows with TTableClient::BulkUpsert().
struct TBulkUpsertSettings : public TOperationRequestSettings<TBulkUpsertSettings> {
    //! Sets serialized Ydb::Formats::CsvSettings for CSV input. An empty value uses the format defaults.
    FLUENT_SETTING_DEFAULT(std::string, FormatSettings, "");

    //! Overrides the client's default retry policy for this request.
    FLUENT_SETTING_OPTIONAL(TRetryOperationSettings, RetrySettings);
    google::protobuf::Arena* Arena_ = nullptr;

    //! Supplies the protobuf arena for the typed-row request. The caller must keep it alive
    //! until the request future completes.
    TBulkUpsertSettings& Arena(google::protobuf::Arena* arena) { Arena_ = arena; return *this; }

    // Internal: BulkUpsert retry backup hook.
    std::shared_ptr<NRetry::TBulkUpsertRetryState> RetryRowsState_;
};

//! Settings for reading rows by primary key with TTableClient::ReadRows().
struct TReadRowsSettings : public TOperationRequestSettings<TReadRowsSettings> {
    //! Overrides the client's default retry policy for this request.
    FLUENT_SETTING_OPTIONAL(TRetryOperationSettings, RetrySettings);
};

//! Settings for streaming a legacy scan query.
struct TStreamExecScanQuerySettings : public TRequestSettings<TStreamExecScanQuerySettings> {
    //! Requests the query plan without executing the query.
    FLUENT_SETTING_DEFAULT(bool, Explain, false);

    //! Selects the level of runtime query statistics to collect.
    FLUENT_SETTING_DEFAULT(ECollectQueryStatsMode, CollectQueryStats, ECollectQueryStatsMode::None);

    //! Requests full query compilation diagnostics.
    //! @deprecated Set CollectQueryStats to Full or higher and read TQueryStats::GetMeta().
    FLUENT_SETTING_DEFAULT(bool, CollectFullDiagnostics, false);
};

enum class EDataFormat {
    ApacheArrow = 1,
    CSV = 2,
};

//! Manages Table Service sessions and performs table operations such as bulk upserts and key reads.
//! Use NYdb::NQuery::TQueryClient for new query execution code.
class TTableClient {
    template <typename, typename, bool>
    friend class NRetry::Async::TRetryContext;
    template <typename, typename, bool>
    friend class NRetry::Sync::TRetryContext;
    friend class TSession;
    friend class TTransaction;
    friend class TSessionPool;

public:
    using TOperationFunc = std::function<TAsyncStatus(TSession session)>;
    using TOperationSyncFunc = std::function<TStatus(TSession session)>;
    using TOperationWithoutSessionFunc = std::function<TAsyncStatus(TTableClient& tableClient)>;
    using TOperationWithoutSessionSyncFunc = std::function<TStatus(TTableClient& tableClient)>;
    using TSettings = TClientSettings;
    using TSession = TSession;
    using TCreateSessionSettings = TCreateSessionSettings;
    using TAsyncCreateSessionResult = TAsyncCreateSessionResult;

public:
    //! Constructs a Table Service client using the supplied driver and settings.
    TTableClient(const TDriver& driver, const TClientSettings& settings = TClientSettings());

    //! Creates a standalone server session outside the client's session pool.
    TAsyncCreateSessionResult CreateSession(const TCreateSessionSettings& settings = TCreateSessionSettings());

    //! Acquires a pooled session or creates one if no idle session is available.
    //! The result may carry CLIENT_RESOURCE_EXHAUSTED when the pool's active-session limit is reached.
    TAsyncCreateSessionResult GetSession(const TCreateSessionSettings& settings = TCreateSessionSettings());

    //! Returns the number of active sessions held by callers of GetSession().
    int64_t GetActiveSessionCount() const;

    //! Returns the maximum number of active sessions callers may hold from the pool.
    int64_t GetActiveSessionsLimit() const;

    //! Returns the number of idle sessions currently available in the pool.
    int64_t GetCurrentPoolSize() const;

    //! Returns whether the current thread is running a retry callback.
    bool GetInRetryOperationContext() const;

    //! Sets the thread-local flag used by SDK retry wrappers to suppress nested retries.
    void SetInRetryOperationContext(bool value);

    //! Returns a builder for a table definition.
    TTableBuilder GetTableBuilder();

    //! Returns a builder for query parameters.
    TParamsBuilder GetParamsBuilder() const;

    //! Returns a builder for YDB types.
    TTypeBuilder GetTypeBuilder();

    //! Runs an asynchronous callback with a pooled session and retries retryable failures.
    //! The callback may run multiple times and must honor the configured idempotency.
    TAsyncStatus RetryOperation(TOperationFunc&& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Retries an asynchronous callback with a pooled session and returns only its final status.
    template<typename TResult>
    TAsyncStatus RetryOperation(std::function<NThreading::TFuture<TResult>(TSession session)>&& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Retries a copy of an asynchronous callback with a pooled session and returns only its final status.
    template<typename TResult>
    TAsyncStatus RetryOperation(const std::function<NThreading::TFuture<TResult>(TSession session)>& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Runs a blocking retry loop for a synchronous callback with a pooled session.
    TStatus RetryOperationSync(const TOperationSyncFunc& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Runs an asynchronous callback with this client and retries retryable failures without acquiring a session.
    //! The callback may run multiple times and must honor the configured idempotency.
    TAsyncStatus RetryOperation(TOperationWithoutSessionFunc&& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Retries an asynchronous callback with this client and returns only its final status.
    template<typename TResult>
    TAsyncStatus RetryOperation(std::function<NThreading::TFuture<TResult>(TTableClient& tableClient)>&& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Retries a copy of an asynchronous callback with this client and returns only its final status.
    template<typename TResult>
    TAsyncStatus RetryOperation(const std::function<NThreading::TFuture<TResult>(TTableClient& tableClient)>& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Runs a blocking retry loop for a synchronous callback with this client, without acquiring a session.
    TStatus RetryOperationSync(const TOperationWithoutSessionSyncFunc& operation,
        const TRetryOperationSettings& settings = TRetryOperationSettings());

    //! Stops background work and returns a future that completes when the pool has drained.
    //! The client closes any sessions returned after this call. Call Stop() after the final use of the client.
    NThreading::TFuture<void> Stop();

    //! Upserts a batch without an explicit session or transaction. A failed request may have written some rows.
    //! @param table Path to the table.
    //! @param rows List of structs with every primary-key column and the non-key columns to update.
    //! @param settings Request and retry settings.
    TAsyncBulkUpsertResult BulkUpsert(const std::string& table, TValue&& rows,
        const TBulkUpsertSettings& settings = TBulkUpsertSettings());

    //! Upserts a serialized batch without a transaction. A failed request may have written some rows.
    //! @param table Path to the table.
    //! @param format Encoding of the batch.
    //! @param data Serialized Arrow record batch or CSV data.
    //! @param schema Serialized Arrow schema for ApacheArrow input. CSV ignores this parameter.
    //! @param settings Request, format, and retry settings.
    TAsyncBulkUpsertResult BulkUpsert(const std::string& table, EDataFormat format,
        const std::string& data, const std::string& schema = {}, const TBulkUpsertSettings& settings = TBulkUpsertSettings());

    //! Reads rows by primary key without a transaction.
    //! @param table Path to the table.
    //! @param keys List of structs with all primary-key columns for each requested row.
    //! @param columns Columns to return. An empty list selects all columns.
    //! @param settings Request and retry settings.
    TAsyncReadRowsResult ReadRows(const std::string& table, TValue&& keys, const std::vector<std::string>& columns = {},
        const TReadRowsSettings& settings = TReadRowsSettings());

    //! Streams results from a read-only scan query without parameters.
    //! @deprecated Prefer NYdb::NQuery::TQueryClient::StreamExecuteQuery() for new code.
    //! Scan queries remain useful for long-running reads of row tables.
    TAsyncScanQueryPartIterator StreamExecuteScanQuery(const std::string& query,
        const TStreamExecScanQuerySettings& settings = TStreamExecScanQuerySettings());

    //! Streams results from a parameterized read-only scan query.
    //! @deprecated Prefer NYdb::NQuery::TQueryClient::StreamExecuteQuery() for new code.
    //! Scan queries remain useful for long-running reads of row tables.
    TAsyncScanQueryPartIterator StreamExecuteScanQuery(const std::string& query, const TParams& params,
        const TStreamExecScanQuerySettings& settings = TStreamExecScanQuerySettings());

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

struct TTxOnlineSettings {
    using TSelf = TTxOnlineSettings;

    TTxOnlineSettings() {}

    //! Allows reads within an online read-only transaction to use different snapshots.
    FLUENT_SETTING_DEFAULT(bool, AllowInconsistentReads, false);
};


class TTxSettings {
    friend class TTableClient;

public:
    using TSelf = TTxSettings;

    TTxSettings()
        : Mode_(TS_SERIALIZABLE_RW) {}

    static TTxSettings SerializableRW() {
        return TTxSettings(TS_SERIALIZABLE_RW);
    }

    static TTxSettings OnlineRO(const TTxOnlineSettings& settings = TTxOnlineSettings()) {
        return TTxSettings(TS_ONLINE_RO).OnlineSettings(settings);
    }

    static TTxSettings StaleRO() {
        return TTxSettings(TS_STALE_RO);
    }

    static TTxSettings SnapshotRO() {
        return TTxSettings(TS_SNAPSHOT_RO);
    }

    static TTxSettings SnapshotRW() {
        return TTxSettings(TS_SNAPSHOT_RW);
    }

    static TTxSettings StrictSerializableRW() {
        return TTxSettings(TS_STRICT_SERIALIZABLE_RW);
    }

    void Out(IOutputStream& out) const {
        switch (Mode_) {
        case TS_SERIALIZABLE_RW:
            out << "SerializableRW";
            break;
        case TS_ONLINE_RO:
            out << "OnlineRO";
            break;
        case TS_STALE_RO:
            out << "StaleRO";
            break;
        case TS_SNAPSHOT_RO:
            out << "SnapshotRO";
            break;
        case TS_SNAPSHOT_RW:
            out << "SnapshotRW";
            break;
        case TS_STRICT_SERIALIZABLE_RW:
            out << "StrictSerializableRW";
            break;
        default:
            out << "Unknown";
            break;
        }
    }

private:
    enum ETransactionMode {
        TS_SERIALIZABLE_RW,
        TS_ONLINE_RO,
        TS_STALE_RO,
        TS_SNAPSHOT_RO,
        TS_SNAPSHOT_RW,
        TS_STRICT_SERIALIZABLE_RW,
    };

    //! Configures online read-only transaction behavior.
    FLUENT_SETTING(TTxOnlineSettings, OnlineSettings);

private:
    TTxSettings(ETransactionMode mode)
        : Mode_(mode) {}

    ETransactionMode Mode_;
};

enum class EAutoPartitioningPolicy {
    Disabled = 1,
    AutoSplit = 2,
    AutoSplitMerge = 3
};

////////////////////////////////////////////////////////////////////////////////

struct TColumnFamilyPolicy {
    using TSelf = TColumnFamilyPolicy;

    //! Sets the name of the column family to configure.
    FLUENT_SETTING_OPTIONAL(std::string, Name);

    //! Sets the storage pool kind for column data.
    FLUENT_SETTING_OPTIONAL(std::string, Data);

    //! Sets the storage pool kind for external data.
    FLUENT_SETTING_OPTIONAL(std::string, External);

    //! Requests that the column family's data be kept in memory.
    FLUENT_SETTING_OPTIONAL(bool, KeepInMemory);

    //! Enables compression for the column family.
    FLUENT_SETTING_OPTIONAL(bool, Compressed);
};

struct TStoragePolicy {
    using TSelf = TStoragePolicy;

    //! Selects a named storage policy preset.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! Sets the storage pool kind for the system log.
    FLUENT_SETTING_OPTIONAL(std::string, SysLog);

    //! Sets the storage pool kind for the log.
    FLUENT_SETTING_OPTIONAL(std::string, Log);

    //! Sets the storage pool kind for table data.
    FLUENT_SETTING_OPTIONAL(std::string, Data);

    //! Sets the storage pool kind for external data.
    FLUENT_SETTING_OPTIONAL(std::string, External);

    //! Appends a storage policy for a column family.
    FLUENT_SETTING_VECTOR(TColumnFamilyPolicy, ColumnFamilies);
};

struct TPartitioningPolicy {
    using TSelf = TPartitioningPolicy;

    //! Selects a named partitioning policy preset.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! Selects whether partitions can split automatically or both split and merge.
    FLUENT_SETTING_OPTIONAL(EAutoPartitioningPolicy, AutoPartitioning);

    //! Initializes the table with the given number of evenly spaced partitions.
    //! Requires the leading primary-key column to be Uint32 or Uint64.
    FLUENT_SETTING_OPTIONAL(uint64_t, UniformPartitions);

    //! Initializes partitions using explicit primary-key boundaries. Use instead of UniformPartitions.
    FLUENT_SETTING_OPTIONAL(TExplicitPartitions, ExplicitPartitions);
};

struct TReplicationPolicy {
    using TSelf = TReplicationPolicy;

    //! Selects a named replication policy preset.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! Sets the number of read-only replicas. Zero uses the preset's count.
    FLUENT_SETTING_OPTIONAL(uint32_t, ReplicasCount);

    //! Creates the requested number of replicas in each availability zone.
    FLUENT_SETTING_OPTIONAL(bool, CreatePerAvailabilityZone);

    //! Allows a read-only replica to be promoted to leader.
    FLUENT_SETTING_OPTIONAL(bool, AllowPromotion);
};

////////////////////////////////////////////////////////////////////////////////

//! Selects a table profile and overrides individual policies when creating a table.
struct TCreateTableSettings : public TOperationRequestSettings<TCreateTableSettings> {
    using TSelf = TCreateTableSettings;

    //! Selects a named table profile.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! Selects a named execution policy.
    FLUENT_SETTING_OPTIONAL(std::string, ExecutionPolicy);

    //! Selects a named compaction policy.
    FLUENT_SETTING_OPTIONAL(std::string, CompactionPolicy);

    //! Overrides the profile's partitioning policy.
    FLUENT_SETTING_OPTIONAL(TPartitioningPolicy, PartitioningPolicy);

    //! Overrides the profile's storage policy.
    FLUENT_SETTING_OPTIONAL(TStoragePolicy, StoragePolicy);

    //! Overrides the profile's replication policy.
    FLUENT_SETTING_OPTIONAL(TReplicationPolicy, ReplicationPolicy);
};

////////////////////////////////////////////////////////////////////////////////

//! Request settings for dropping a table.
struct TDropTableSettings : public TOperationRequestSettings<TDropTableSettings> {
    using TOperationRequestSettings<TDropTableSettings>::TOperationRequestSettings;
};

////////////////////////////////////////////////////////////////////////////////

class TAlterStorageSettingsBuilder {
public:
    explicit TAlterStorageSettingsBuilder(TAlterTableSettings& parent)
        : Parent_(parent)
    { }

    TAlterStorageSettingsBuilder& SetTabletCommitLog0(const std::string& media) {
        Builder_.SetTabletCommitLog0(media);
        return *this;
    }

    TAlterStorageSettingsBuilder& SetTabletCommitLog1(const std::string& media) {
        Builder_.SetTabletCommitLog1(media);
        return *this;
    }

    TAlterStorageSettingsBuilder& SetExternal(const std::string& media) {
        Builder_.SetExternal(media);
        return *this;
    }

    TAlterStorageSettingsBuilder& SetStoreExternalBlobs(bool enabled) {
        Builder_.SetStoreExternalBlobs(enabled);
        return *this;
    }

    TAlterStorageSettingsBuilder& SetExternalDataChannelsCount(uint32_t count) {
        Builder_.SetExternalDataChannelsCount(count);
        return *this;
    }

    TAlterTableSettings& EndAlterStorageSettings();

private:
    TAlterTableSettings& Parent_;
    TStorageSettingsBuilder Builder_;
};

class TAlterColumnFamilyBuilder {
public:
    TAlterColumnFamilyBuilder(TAlterTableSettings& parent, const std::string& name)
        : Parent_(parent)
        , Builder_(name)
    { }

    TAlterColumnFamilyBuilder& SetData(const std::string& media) {
        Builder_.SetData(media);
        return *this;
    }

    TAlterColumnFamilyBuilder& SetCompression(EColumnFamilyCompression compression) {
        Builder_.SetCompression(compression);
        return *this;
    }

    TAlterColumnFamilyBuilder& SetCompressionLevel(std::int32_t level) {
        Builder_.SetCompressionLevel(level);
        return *this;
    }

    TAlterColumnFamilyBuilder& SetCacheMode(EColumnFamilyCacheMode cacheMode) {
        Builder_.SetCacheMode(cacheMode);
        return *this;
    }

    TAlterColumnFamilyBuilder& SetKeepInMemory(bool enabled) {
        Builder_.SetKeepInMemory(enabled);
        return *this;
    }

    TAlterTableSettings& EndAddColumnFamily();
    TAlterTableSettings& EndAlterColumnFamily();

private:
    TAlterTableSettings& Parent_;
    TColumnFamilyBuilder Builder_;
};

class TAlterTtlSettingsBuilder {
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

public:
    TAlterTtlSettingsBuilder(TAlterTableSettings& parent);

    TAlterTtlSettingsBuilder& Drop();
    TAlterTtlSettingsBuilder& Set(TTtlSettings&& settings);
    TAlterTtlSettingsBuilder& Set(const TTtlSettings& settings);
    TAlterTtlSettingsBuilder& Set(const std::string& columnName, const TDuration& expireAfter = TDuration::Zero());
    TAlterTtlSettingsBuilder& Set(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter = TDuration::Zero());

    TAlterTableSettings& EndAlterTtlSettings();

private:
    TAlterTableSettings& Parent_;

    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

/**
 * The builder for the metrics configuration for the ALTER TABLE request.
 */
class TAlterMetricsSettingsBuilder {
public:
    /**
     * Start the process of building the metrics configuration for the ALTER TABLE request.
     *
     * @param[in] parent The instance of the ALTER TABLE request builder
     */
    TAlterMetricsSettingsBuilder(TAlterTableSettings& parent);

    /**
     * Configure the ALTER TABLE request to remove the metrics configuration.
     *
     * @return The instance of this builder
     */
    TAlterMetricsSettingsBuilder& Drop();

    /**
     * Configure the ALTER TABLE request to use the given metrics configuration.
     *
     * @param[in] settings The metrics configuration to use
     *
     * @return The instance of this builder
     */
    TAlterMetricsSettingsBuilder& Set(TMetricsSettings&& settings);

    /**
     * Configure the ALTER TABLE request to use the given metrics configuration.
     *
     * @param[in] settings The metrics configuration to use
     *
     * @return The instance of this builder
     */
    TAlterMetricsSettingsBuilder& Set(const TMetricsSettings& settings);

    /**
     * Configure the ALTER TABLE request to use the given metrics level.
     *
     * @param[in] metricsLevel The metrics level
     *
     * @return The instance of this builder
     */
    TAlterMetricsSettingsBuilder& Set(TMetricsSettings::EMetricsLevel metricsLevel);

    /**
     * Complete the building process and finalize the metrics configuration.
     *
     * @return The instance of the ALTER TABLE request builder
     */
    TAlterTableSettings& EndAlterMetricsSettings();

private:
    TAlterTableSettings& Parent_;

    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

class TAlterAttributesBuilder {
public:
    TAlterAttributesBuilder(TAlterTableSettings& parent)
        : Parent_(parent)
    { }

    TAlterAttributesBuilder& Alter(const std::string& key, const std::string& value) {
        AlterAttributes_[key] = value;
        return *this;
    }

    TAlterAttributesBuilder& Add(const std::string& key, const std::string& value) {
        return Alter(key, value);
    }

    TAlterAttributesBuilder& Drop(const std::string& key) {
        return Alter(key, "");
    }

    TAlterTableSettings& EndAlterAttributes();

private:
    TAlterTableSettings& Parent_;
    std::unordered_map<std::string, std::string> AlterAttributes_;
};

class TAlterPartitioningSettingsBuilder {
public:
    explicit TAlterPartitioningSettingsBuilder(TAlterTableSettings& parent)
        : Parent_(parent)
    { }

    TAlterPartitioningSettingsBuilder& SetPartitioningBySize(bool enabled) {
        Builder_.SetPartitioningBySize(enabled);
        return *this;
    }

    TAlterPartitioningSettingsBuilder& SetPartitioningByLoad(bool enabled) {
        Builder_.SetPartitioningByLoad(enabled);
        return *this;
    }

    TAlterPartitioningSettingsBuilder& SetPartitionSizeMb(uint64_t sizeMb) {
        Builder_.SetPartitionSizeMb(sizeMb);
        return *this;
    }

    TAlterPartitioningSettingsBuilder& SetMinPartitionsCount(uint64_t count) {
        Builder_.SetMinPartitionsCount(count);
        return *this;
    }

    TAlterPartitioningSettingsBuilder& SetMaxPartitionsCount(uint64_t count) {
        Builder_.SetMaxPartitionsCount(count);
        return *this;
    }

    TAlterTableSettings& EndAlterPartitioningSettings();

private:
    TAlterTableSettings& Parent_;
    TPartitioningSettingsBuilder Builder_;
};

//! Schema and settings changes for TSession::AlterTable() and TSession::AlterTableLong().
struct TAlterTableSettings : public TOperationRequestSettings<TAlterTableSettings> {
    using TSelf = TAlterTableSettings;
    using TAlterAttributes = std::unordered_map<std::string, std::string>;

    TAlterTableSettings();

    //! Appends a column definition to add to the table.
    FLUENT_SETTING_VECTOR(TTableColumn, AddColumns);

    //! Appends the name of a column to drop from the table.
    FLUENT_SETTING_VECTOR(std::string, DropColumns);

    //! Appends a change to an existing column.
    FLUENT_SETTING_VECTOR(TAlterTableColumn, AlterColumns);

    //! Appends an index definition to build.
    FLUENT_SETTING_VECTOR(TIndexDescription, AddIndexes);
    //! Appends the name of an index to drop.
    FLUENT_SETTING_VECTOR(std::string, DropIndexes);
    //! Appends an index rename, with optional replacement of the destination index.
    FLUENT_SETTING_VECTOR(TRenameIndex, RenameIndexes);

    //! Appends a changefeed definition to create.
    FLUENT_SETTING_VECTOR(TChangefeedDescription, AddChangefeeds);
    //! Appends the name of a changefeed to drop.
    FLUENT_SETTING_VECTOR(std::string, DropChangefeeds);

    //! Moves a column to the named column family.
    TSelf& AlterColumnFamily(std::string name, std::string family) {
        AlterColumns_.emplace_back(std::move(name), std::move(family));
        return *this;
    }

    //! Changes the table's storage settings.
    FLUENT_SETTING_OPTIONAL(TStorageSettings, AlterStorageSettings);

    //! Appends a column family definition to add.
    FLUENT_SETTING_VECTOR(TColumnFamilyDescription, AddColumnFamilies);
    //! Appends changes to an existing column family.
    FLUENT_SETTING_VECTOR(TColumnFamilyDescription, AlterColumnFamilies);

    // Kept as separate methods for MSVC.
    //! Sets or drops TTL according to the supplied change. An empty value leaves TTL unchanged.
    TSelf& AlterTtlSettings(const std::optional<TAlterTtlSettings>& value);
    //! Returns the requested TTL change, if any.
    const std::optional<TAlterTtlSettings>& GetAlterTtlSettings() const;

    //! Sets attributes to update. An empty value for an attribute removes it.
    FLUENT_SETTING(TAlterAttributes, AlterAttributes);

    //! Selects a named compaction policy for the table.
    FLUENT_SETTING(std::string, SetCompactionPolicy);

    //! Changes the table's partitioning settings.
    FLUENT_SETTING_OPTIONAL(TPartitioningSettings, AlterPartitioningSettings);

    //! Enables or disables the primary-key Bloom filter.
    FLUENT_SETTING_OPTIONAL(bool, SetKeyBloomFilter);

    //! Requests compaction for the table.
    FLUENT_SETTING_OPTIONAL(TCompact, Compact);

    //! Sets the placement mode and count of read replicas.
    FLUENT_SETTING_OPTIONAL(TReadReplicasSettings, SetReadReplicasSettings);
    //! Sets the placement mode and count of read replicas.
    TSelf& SetReadReplicasSettings(TReadReplicasSettings::EMode mode, uint64_t readReplicasCount) {
        SetReadReplicasSettings_ = TReadReplicasSettings(mode, readReplicasCount);
        return *this;
    }

    //! Starts configuring changes to storage settings.
    TAlterStorageSettingsBuilder BeginAlterStorageSettings() {
        return TAlterStorageSettingsBuilder(*this);
    }

    //! Starts configuring a new column family.
    TAlterColumnFamilyBuilder BeginAddColumnFamily(const std::string& name) {
        return TAlterColumnFamilyBuilder(*this, name);
    }

    //! Starts configuring changes to an existing column family.
    TAlterColumnFamilyBuilder BeginAlterColumnFamily(const std::string& name) {
        return TAlterColumnFamilyBuilder(*this, name);
    }

    //! Starts configuring a TTL change.
    TAlterTtlSettingsBuilder BeginAlterTtlSettings() {
        return TAlterTtlSettingsBuilder(*this);
    }

    /**
     * Start the process of updating the metrics configuration for the ALTER TABLE request.
     *
     * @return The instance of the metrics configuration builder
     */
    TAlterMetricsSettingsBuilder BeginAlterMetricsSettings() {
        return TAlterMetricsSettingsBuilder(*this);
    }

    /**
     * Return the current metrics configuration for the ALTER TABLE request.
     *
     * @return The current metrics configuration
     */
    const std::optional<TAlterMetricsSettings>& GetAlterMetricsSettings() const;

    /**
     * Update the metrics configuration for the ALTER TABLE request.
     *
     * @param[in] settings The metrics configuration to use
     *
     * @return The instance of this builder
     */
    TSelf& SetAlterMetricsSettings(const std::optional<TAlterMetricsSettings>& settings);

    TAlterAttributesBuilder BeginAlterAttributes() {
        return TAlterAttributesBuilder(*this);
    }

    TAlterPartitioningSettingsBuilder BeginAlterPartitioningSettings() {
        return TAlterPartitioningSettingsBuilder(*this);
    }

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

inline TAlterTableSettings& TAlterStorageSettingsBuilder::EndAlterStorageSettings() {
    return Parent_.AlterStorageSettings(Builder_.Build());
}

inline TAlterTableSettings& TAlterColumnFamilyBuilder::EndAddColumnFamily() {
    return Parent_.AppendAddColumnFamilies(Builder_.Build());
}

inline TAlterTableSettings& TAlterColumnFamilyBuilder::EndAlterColumnFamily() {
    return Parent_.AppendAlterColumnFamilies(Builder_.Build());
}

inline TAlterTableSettings& TAlterAttributesBuilder::EndAlterAttributes() {
    return Parent_.AlterAttributes(AlterAttributes_);
}

inline TAlterTableSettings& TAlterPartitioningSettingsBuilder::EndAlterPartitioningSettings() {
    return Parent_.AlterPartitioningSettings(Builder_.Build());
}

////////////////////////////////////////////////////////////////////////////////

//! Request settings for copying one table.
struct TCopyTableSettings : public TOperationRequestSettings<TCopyTableSettings> {};

//! Request settings for a consistent copy of several tables.
struct TCopyTablesSettings : public TOperationRequestSettings<TCopyTablesSettings> {};

//! Request settings for renaming tables together.
struct TRenameTablesSettings : public TOperationRequestSettings<TRenameTablesSettings> {};

//! Selects additional metadata to fetch alongside the table schema.
struct TDescribeTableSettings : public TOperationRequestSettings<TDescribeTableSettings> {
    //! Includes the primary-key boundaries between partitions.
    FLUENT_SETTING_DEFAULT(bool, WithKeyShardBoundary, false);

    //! Includes table-level statistics, such as estimated row count and storage size.
    FLUENT_SETTING_DEFAULT(bool, WithTableStatistics, false);

    //! Includes per-partition statistics. Requires WithTableStatistics.
    FLUENT_SETTING_DEFAULT(bool, WithPartitionStatistics, false);

    //! Includes current sequence state in column definitions.
    FLUENT_SETTING_DEFAULT(bool, WithSetVal, false);

    //! Includes partition leader node IDs. Requires WithPartitionStatistics.
    FLUENT_SETTING_DEFAULT(bool, WithShardNodesInfo, false);
};

//! Request settings for describing an external data source.
struct TDescribeExternalDataSourceSettings : public TOperationRequestSettings<TDescribeExternalDataSourceSettings> {};

//! Request settings for describing an external table.
struct TDescribeExternalTableSettings : public TOperationRequestSettings<TDescribeExternalTableSettings> {};

//! Request settings for describing a system view.
struct TDescribeSystemViewSettings : public TOperationRequestSettings<TDescribeSystemViewSettings> {};

//! Settings for explaining a query through Table Service.
struct TExplainDataQuerySettings : public TOperationRequestSettings<TExplainDataQuerySettings> {
    //! Includes full compilation diagnostics in the explain result.
    FLUENT_SETTING_DEFAULT(bool, WithCollectFullDiagnostics, false);
};

//! Request settings for preparing a query in a Table Service session.
struct TPrepareDataQuerySettings : public TOperationRequestSettings<TPrepareDataQuerySettings> {};

//! Settings for executing a data query through Table Service.
struct TExecDataQuerySettings : public TOperationRequestSettings<TExecDataQuerySettings> {
    //! Controls whether the server retains the query in its cache.
    FLUENT_SETTING_OPTIONAL(bool, KeepInQueryCache);

    //! Selects which execution statistics to collect.
    FLUENT_SETTING_OPTIONAL(ECollectQueryStatsMode, CollectQueryStats);
};

//! Request settings for executing a schema query through Table Service.
struct TExecSchemeQuerySettings : public TOperationRequestSettings<TExecSchemeQuerySettings> {};

//! Request settings for starting an interactive transaction.
struct TBeginTxSettings : public TOperationRequestSettings<TBeginTxSettings> {};

//! Request settings for committing an interactive transaction.
struct TCommitTxSettings : public TOperationRequestSettings<TCommitTxSettings> {
    //! Selects which statistics to collect when committing the transaction.
    FLUENT_SETTING_OPTIONAL(ECollectQueryStatsMode, CollectQueryStats);
};

//! Request settings for rolling back an interactive transaction.
struct TRollbackTxSettings : public TOperationRequestSettings<TRollbackTxSettings> {};

//! Request settings for explicitly closing a session.
struct TCloseSessionSettings : public TOperationRequestSettings<TCloseSessionSettings> {};

//! Request settings for keeping a session alive.
struct TKeepAliveSettings : public TOperationRequestSettings<TKeepAliveSettings> {};

//! Settings for streaming a primary-key range with TSession::ReadTable().
struct TReadTableSettings : public TRequestSettings<TReadTableSettings> {

    using TSelf = TReadTableSettings;

    //! Sets the lower primary-key bound, including whether the bound itself is included.
    FLUENT_SETTING_OPTIONAL(TKeyBound, From);

    //! Sets the upper primary-key bound, including whether the bound itself is included.
    FLUENT_SETTING_OPTIONAL(TKeyBound, To);

    //! Appends a column to return. An empty list selects all columns.
    FLUENT_SETTING_VECTOR(std::string, Columns);

    //! Requests rows in primary-key order.
    FLUENT_SETTING_FLAG(Ordered);

    //! Limits the total number of rows returned by the stream.
    FLUENT_SETTING_OPTIONAL(uint64_t, RowLimit);

    //! Controls whether to read from a server-side snapshot.
    FLUENT_SETTING_OPTIONAL(bool, UseSnapshot);

    //! Gives the server a best-effort batch size limit in bytes.
    FLUENT_SETTING_OPTIONAL(uint64_t, BatchLimitBytes);

    //! Gives the server a best-effort limit on rows per batch.
    FLUENT_SETTING_OPTIONAL(uint64_t, BatchLimitRows);

    //! Wraps values from non-nullable columns in optional types in the result.
    FLUENT_SETTING_OPTIONAL(bool, ReturnNotNullAsOptional);
};

//! Represents a server-side Table Service session. Use one request at a time per session.
//! Releasing the last handle to a healthy pooled session makes it available for reuse.
class TSession {
    friend class TTableClient;
    friend class TDataQuery;
    friend class TTransaction;
    friend class TSessionPool;
    friend class NRetry::TRetryDeadlineHelper<TTableClient>;

public:
    //! Creates a table at path using the supplied schema and settings.
    TAsyncStatus CreateTable(const std::string& path, TTableDescription&& tableDesc,
        const TCreateTableSettings& settings = TCreateTableSettings());

    //! Drops the table at path.
    TAsyncStatus DropTable(const std::string& path, const TDropTableSettings& settings = TDropTableSettings());

    //! Applies schema or configuration changes and returns their status.
    TAsyncStatus AlterTable(const std::string& path, const TAlterTableSettings& settings = TAlterTableSettings());

    //! Applies schema or configuration changes and returns the operation for tracking long-running work.
    TAsyncOperation AlterTableLong(const std::string& path, const TAlterTableSettings& settings = TAlterTableSettings());

    //! Creates a copy of the table at src under the destination path dst.
    TAsyncStatus CopyTable(const std::string& src, const std::string& dst,
        const TCopyTableSettings& settings = TCopyTableSettings());

    //! Creates consistent copies of the tables identified by the source and destination pairs.
    TAsyncStatus CopyTables(const std::vector<TCopyItem>& copyItems,
        const TCopyTablesSettings& settings = TCopyTablesSettings());

    //! Moves or renames the supplied tables in a single operation.
    TAsyncStatus RenameTables(const std::vector<TRenameItem>& renameItems,
        const TRenameTablesSettings& settings = TRenameTablesSettings());

    //! Returns the table schema and any additional metadata selected in settings.
    TAsyncDescribeTableResult DescribeTable(const std::string& path,
        const TDescribeTableSettings& settings = TDescribeTableSettings());

    //! Returns the configuration of an external data source.
    TAsyncDescribeExternalDataSourceResult DescribeExternalDataSource(const std::string& path,
        const TDescribeExternalDataSourceSettings& settings = {});

    //! Returns the schema and data source configuration of an external table.
    TAsyncDescribeExternalTableResult DescribeExternalTable(const std::string& path,
        const TDescribeExternalTableSettings& settings = {});

    //! Returns the schema and metadata of a system view.
    TAsyncDescribeSystemViewResult DescribeSystemView(const std::string& path,
        const TDescribeSystemViewSettings& settings = {});

    //! Begins an interactive transaction bound to this session.
    TAsyncBeginTransactionResult BeginTransaction(const TTxSettings& txSettings = TTxSettings(),
        const TBeginTxSettings& settings = TBeginTxSettings());

    //! Compiles a data query and returns its execution plan and syntax tree.
    //! @deprecated Use NYdb::NQuery::TQueryClient::ExecuteQuery() with NYdb::NQuery::EExecMode::Explain.
    TAsyncExplainDataQueryResult ExplainDataQuery(const std::string& query,
        const TExplainDataQuerySettings& settings = TExplainDataQuerySettings());

    //! Prepares a data query and returns a handle for subsequent execution.
    //! @deprecated Pass parameterized YQL to NYdb::NQuery::TQueryClient::ExecuteQuery() for new code.
    TAsyncPrepareQueryResult PrepareDataQuery(const std::string& query,
        const TPrepareDataQuerySettings& settings = TPrepareDataQuerySettings());

    //! Executes a data query with the supplied transaction control and buffers the result sets.
    //! @deprecated Use NYdb::NQuery::TQueryClient::ExecuteQuery() or NYdb::NQuery::TSession::ExecuteQuery().
    TAsyncDataQueryResult ExecuteDataQuery(const std::string& query, const TTxControl& txControl,
        const TExecDataQuerySettings& settings = TExecDataQuerySettings());

    //! Executes a parameterized data query with the supplied transaction control.
    //! @deprecated Use NYdb::NQuery::TQueryClient::ExecuteQuery() or NYdb::NQuery::TSession::ExecuteQuery().
    TAsyncDataQueryResult ExecuteDataQuery(const std::string& query, const TTxControl& txControl,
        const TParams& params, const TExecDataQuerySettings& settings = TExecDataQuerySettings());

    //! Executes a data query, moving the supplied parameters into the request.
    //! @deprecated Use NYdb::NQuery::TQueryClient::ExecuteQuery() or NYdb::NQuery::TSession::ExecuteQuery().
    TAsyncDataQueryResult ExecuteDataQuery(const std::string& query, const TTxControl& txControl,
        TParams&& params, const TExecDataQuerySettings& settings = TExecDataQuerySettings());

    //! Executes YQL schema statements such as CREATE TABLE or ALTER TABLE.
    //! @deprecated Use NYdb::NQuery::TQueryClient::ExecuteQuery() for schema statements.
    TAsyncStatus ExecuteSchemeQuery(const std::string& query,
        const TExecSchemeQuerySettings& settings = TExecSchemeQuerySettings());

    //! Opens a stream of rows from a table, optionally restricted to a primary-key range.
    TAsyncTablePartIterator ReadTable(const std::string& path,
        const TReadTableSettings& settings = TReadTableSettings());

    //! Explicitly closes the server-side session and releases its resources.
    TAsyncStatus Close(const TCloseSessionSettings& settings = TCloseSessionSettings());

    //! Keeps the server-side session alive and returns its current state.
    TAsyncKeepAliveResult KeepAlive(const TKeepAliveSettings& settings = TKeepAliveSettings());

    //! Clears the client-side cache of prepared queries for this session.
    void InvalidateQueryCache();

    //! Returns a builder for a table definition.
    TTableBuilder GetTableBuilder();

    //! Returns a builder for query parameters.
    TParamsBuilder GetParamsBuilder();

    //! Returns a builder for YDB types.
    TTypeBuilder GetTypeBuilder();

    //! Returns the server-side session identifier.
    const std::string& GetId() const;

    //! Returns the deadline propagated to this session by a retry operation, when present.
    const std::optional<TDeadline>& GetPropagatedDeadline() const;

    class TImpl;
private:
    TSession(std::shared_ptr<TTableClient::TImpl> client, const std::string& sessionId, const std::string& endpointId, bool isOwnedBySessionPool);
    TSession(std::shared_ptr<TTableClient::TImpl> client, std::shared_ptr<TSession::TImpl> SessionImpl_);

    void SetPropagatedDeadline(const TDeadline& deadline);

    std::shared_ptr<TTableClient::TImpl> Client_;
    std::shared_ptr<TSession::TImpl> SessionImpl_;
};

////////////////////////////////////////////////////////////////////////////////

template<typename TResult>
TAsyncStatus TTableClient::RetryOperation(
    std::function<NThreading::TFuture<TResult>(TSession session)>&& operation,
    const TRetryOperationSettings& settings)
{
    return RetryOperation([operation = std::move(operation)] (TSession session) {
        return operation(session).Apply([] (const NThreading::TFuture<TResult>& result) {
            return NThreading::MakeFuture<TStatus>(result.GetValue());
        });
    }, settings);
}

template<typename TResult>
TAsyncStatus TTableClient::RetryOperation(
    const std::function<NThreading::TFuture<TResult>(TSession session)>& operation,
    const TRetryOperationSettings& settings)
{
    return RetryOperation([operation] (TSession session) {
        return operation(session).Apply([] (const NThreading::TFuture<TResult>& result) {
            return NThreading::MakeFuture<TStatus>(result.GetValue());
        });
    }, settings);
}

template<typename TResult>
TAsyncStatus TTableClient::RetryOperation(
    std::function<NThreading::TFuture<TResult>(TTableClient& tableClient)>&& operation,
    const TRetryOperationSettings& settings)
{
    return RetryOperation([operation = std::move(operation)] (TTableClient& tableClient) {
        return operation(tableClient).Apply([] (const NThreading::TFuture<TResult>& result) {
            return NThreading::MakeFuture<TStatus>(result.GetValue());
        });
    }, settings);
}

template<typename TResult>
TAsyncStatus TTableClient::RetryOperation(
    const std::function<NThreading::TFuture<TResult>(TTableClient& tableClient)>& operation,
    const TRetryOperationSettings& settings)
{
    return RetryOperation([operation] (TTableClient& tableClient) {
        return operation(tableClient).Apply([] (const NThreading::TFuture<TResult>& result) {
            return NThreading::MakeFuture<TStatus>(result.GetValue());
        });
    }, settings);
}

////////////////////////////////////////////////////////////////////////////////

//! Represents an interactive transaction bound to a Table Service session.
class TTransaction : public TTransactionBase {
    friend class TTableClient;

public:
    //! Returns whether this handle has a non-empty server-side transaction ID.
    bool IsActive() const;

    //! Runs precommit callbacks and asynchronously commits the transaction.
    TAsyncCommitTransactionResult Commit(const TCommitTxSettings& settings = TCommitTxSettings());

    //! Asynchronously rolls back the transaction and runs failure callbacks.
    TAsyncStatus Rollback(const TRollbackTxSettings& settings = TRollbackTxSettings());

    //! Returns the session that owns this transaction.
    TSession GetSession() const;

    //! Registers a callback to run before commit.
    void AddPrecommitCallback(TPrecommitTransactionCallback cb) override;

    //! Registers a callback to run after commit failure or rollback.
    void AddOnFailureCallback(TOnFailureTransactionCallback cb) override;

private:
    TTransaction(const TSession& session, const std::string& txId);

    TAsyncStatus Precommit() const;
    NThreading::TFuture<void> ProcessFailure() const;

    class TImpl;

    std::shared_ptr<TImpl> TransactionImpl_;
};

////////////////////////////////////////////////////////////////////////////////

//! Selects how a data query participates in a transaction.
class TTxControl {
    friend class TTableClient;

public:
    using TSelf = TTxControl;

    //! Executes the query in an existing transaction.
    static TTxControl Tx(const TTransaction& tx) {
        return TTxControl(tx);
    }

    //! Starts a transaction with the supplied settings when the query runs.
    static TTxControl BeginTx(const TTxSettings& settings = TTxSettings()) {
        return TTxControl(settings);
    }

    //! Requests a commit after executing the query in the selected or newly started transaction.
    FLUENT_SETTING_FLAG(CommitTx);

private:
    TTxControl(const TTransaction& tx);
    TTxControl(const TTxSettings& begin);

private:
    std::optional<TTransaction> Tx_;
    TTxSettings BeginTx_;
};

//! Holds a prepared data query and the Table Service session used to execute it.
class TDataQuery {
    friend class TTableClient;
    friend class TSession;

public:
    //! Returns the server-side prepared query ID.
    const std::string& GetId() const;

    //! Returns the original query text when the client retained it.
    const std::optional<std::string>& GetText() const;

    //! Creates a parameter builder initialized with the declared parameter types.
    TParamsBuilder GetParamsBuilder() const;

    //! Returns the declared parameter names and their types.
    std::map<std::string, TType> GetParameterTypes() const;

    //! Executes the prepared query without parameters.
    //! @deprecated Pass the query text to NYdb::NQuery::TSession::ExecuteQuery() for new code.
    TAsyncDataQueryResult Execute(const TTxControl& txControl,
        const TExecDataQuerySettings& settings = TExecDataQuerySettings());

    //! Executes the prepared query with the supplied parameters.
    //! @deprecated Pass the query text and parameters to NYdb::NQuery::TSession::ExecuteQuery().
    TAsyncDataQueryResult Execute(const TTxControl& txControl, const TParams& params,
        const TExecDataQuerySettings& settings = TExecDataQuerySettings());

    //! Executes the prepared query, moving the supplied parameters into the request.
    //! @deprecated Pass the query text and parameters to NYdb::NQuery::TSession::ExecuteQuery().
    TAsyncDataQueryResult Execute(const TTxControl& txControl, TParams&& params,
        const TExecDataQuerySettings& settings = TExecDataQuerySettings());

private:
    TDataQuery(const TSession& session, const std::string& text, const std::string& id);
    TDataQuery(const TSession& session, const std::string& text, const std::string& id,
        const ::google::protobuf::Map<TStringType, Ydb::Type>& types);

    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

//! Contains the status of preparing a data query and its prepared handle.
class TPrepareQueryResult : public TStatus {
public:
    TPrepareQueryResult(TStatus&& status, const TDataQuery& query, bool fromCache);

    //! Returns the prepared query on success. Throws on an unsuccessful status.
    TDataQuery GetQuery() const;
    //! Reports whether the query came from the cache. Requires a successful status.
    bool IsQueryFromCache() const;

private:
    TDataQuery PreparedQuery_;
    bool FromCache_;
};

//! Represents result of ExplainDataQuery call
class TExplainQueryResult : public TStatus {
public:
    TExplainQueryResult(TStatus&& status, std::string&& plan, std::string&& ast, std::string&& diagnostics);

    //! Returns the execution plan. Requires a successful status.
    const std::string& GetPlan() const;
    //! Returns the query's abstract syntax tree. Requires a successful status.
    const std::string& GetAst() const;
    //! Returns the compilation diagnostics, when requested. Requires a successful status.
    const std::string& GetDiagnostics() const;

private:
    std::string Plan_;
    std::string Ast_;
    std::string Diagnostics_;
};

//! Represents result of DescribeTable call
class TDescribeTableResult : public NScheme::TDescribePathResult {
public:
    TDescribeTableResult(TStatus&& status, Ydb::Table::DescribeTableResult&& desc,
        const TDescribeTableSettings& describeSettings);

    //! Returns the table description on success. Throws on an unsuccessful status.
    TTableDescription GetTableDescription() const;

private:
    TTableDescription TableDescription_;
};

class TDataQueryResult : public TStatus {
public:
    TDataQueryResult(TStatus&& status, std::vector<TResultSet>&& resultSets, const std::optional<TTransaction>& transaction,
        const std::optional<TDataQuery>& dataQuery, bool fromCache, const std::optional<TQueryStats>& queryStats);

    //! Returns all result sets in statement order.
    const std::vector<TResultSet>& GetResultSets() const;
    //! Moves all result sets out of this result.
    std::vector<TResultSet> ExtractResultSets() &&;
    //! Returns a copy of the result set at the zero-based index. Throws if the index is out of range.
    TResultSet GetResultSet(size_t resultIndex) const;

    //! Returns a parser for the result set at the zero-based index.
    TResultSetParser GetResultSetParser(size_t resultIndex) const;

    //! Returns the transaction handle when the server returns transaction metadata.
    std::optional<TTransaction> GetTransaction() const;

    //! Returns the prepared query handle when available.
    std::optional<TDataQuery> GetQuery() const;
    //! Reports whether the query came from a cache.
    bool IsQueryFromCache() const;

    //! Returns execution statistics when collected.
    const std::optional<TQueryStats>& GetStats() const;

    //! Returns the execution plan from the statistics, or an empty string if no plan was collected.
    const std::string GetQueryPlan() const;

private:
    std::optional<TTransaction> Transaction_;
    std::vector<TResultSet> ResultSets_;
    std::optional<TDataQuery> DataQuery_;
    bool FromCache_;
    std::optional<TQueryStats> QueryStats_;
};

class TReadTableSnapshot {
public:
    TReadTableSnapshot(uint64_t step, uint64_t txId)
        : Step_(step)
        , TxId_(txId)
    {}

    uint64_t GetStep() const { return Step_; }
    uint64_t GetTxId() const { return TxId_; }

private:
    uint64_t Step_;
    uint64_t TxId_;
};

using TVirtualTimestamp = TReadTableSnapshot;

template<typename TPart>
class TSimpleStreamPart : public TStreamPartStatus {
public:
    const TPart& GetPart() const { return Part_; }

    TPart ExtractPart() { return std::move(Part_); }

    TSimpleStreamPart(TPart&& part, TStatus&& status,
            std::optional<TReadTableSnapshot> snapshot = std::nullopt)
        : TStreamPartStatus(std::move(status))
        , Part_(std::move(part))
        , Snapshot_(std::move(snapshot))
    {}

    const std::optional<TReadTableSnapshot>& GetSnapshot() { return Snapshot_; }

private:
    TPart Part_;
    std::optional<TReadTableSnapshot> Snapshot_;
};

template<typename TPart>
using TAsyncSimpleStreamPart = NThreading::TFuture<TSimpleStreamPart<TPart>>;

class TTablePartIterator : public TStatus {
    friend class TSession;
public:
    //! Reads the next batch from a successfully opened table stream. Use EOS() on the part to detect the end.
    TAsyncSimpleStreamPart<TResultSet> ReadNext();
    class TReaderImpl;
private:
    TTablePartIterator(
        std::shared_ptr<TReaderImpl> impl,
        TPlainStatus&& status
    );
    std::shared_ptr<TReaderImpl> ReaderImpl_;
};

using TReadTableResultPart = TSimpleStreamPart<TResultSet>;

class TScanQueryPart : public TStreamPartStatus {
public:
    bool HasResultSet() const { return ResultSet_.has_value(); }
    const TResultSet& GetResultSet() const { return *ResultSet_; }
    TResultSet ExtractResultSet() { return std::move(*ResultSet_); }

    bool HasQueryStats() const { return QueryStats_.has_value(); }
    const TQueryStats& GetQueryStats() const { return *QueryStats_; }
    TQueryStats ExtractQueryStats() { return std::move(*QueryStats_); }

    //! @deprecated Check HasQueryStats() and inspect TQueryStats::GetMeta().
    bool HasDiagnostics() const { return Diagnostics_.has_value(); }
    //! @deprecated Use GetQueryStats().GetMeta().
    const std::string& GetDiagnostics() const { return *Diagnostics_; }
    //! @deprecated Use GetQueryStats().GetMeta().
    std::string&& ExtractDiagnostics() { return std::move(*Diagnostics_); }

    bool HasVirtualTimestamp() const { return Vt_.has_value(); }
    const TVirtualTimestamp& GetVirtualTimestamp() const { return *Vt_; }
    TVirtualTimestamp&& ExtractVirtualTimestamp() { return std::move(*Vt_); }

    TScanQueryPart(TStatus&& status)
        : TStreamPartStatus(std::move(status))
    {}

    TScanQueryPart(TStatus&& status, const std::optional<TQueryStats>& queryStats, const std::optional<std::string>& diagnostics)
        : TStreamPartStatus(std::move(status))
        , QueryStats_(queryStats)
        , Diagnostics_(diagnostics)
    {}

    TScanQueryPart(TStatus&& status, TResultSet&& resultSet, const std::optional<TQueryStats>& queryStats,
        const std::optional<std::string>& diagnostics, std::optional<TVirtualTimestamp>&& vt)
        : TStreamPartStatus(std::move(status))
        , ResultSet_(std::move(resultSet))
        , QueryStats_(queryStats)
        , Diagnostics_(diagnostics)
        , Vt_(std::move(vt))
    {}

private:
    std::optional<TResultSet> ResultSet_;
    std::optional<TQueryStats> QueryStats_;
    std::optional<std::string> Diagnostics_;
    std::optional<TVirtualTimestamp> Vt_;
};

using TAsyncScanQueryPart = NThreading::TFuture<TScanQueryPart>;

class TScanQueryPartIterator : public TStatus {
    friend class TTableClient;
public:
    //! Reads the next part from a successfully opened scan stream. Use EOS() on the part to detect the end.
    TAsyncScanQueryPart ReadNext();
    class TReaderImpl;
private:
    TScanQueryPartIterator(
        std::shared_ptr<TReaderImpl> impl,
        TPlainStatus&& status
    );
    std::shared_ptr<TReaderImpl> ReaderImpl_;
};

class TBeginTransactionResult : public TStatus {
public:
    TBeginTransactionResult(TStatus&& status, TTransaction transaction);

    //! Returns the started transaction. Throws on an unsuccessful status.
    const TTransaction& GetTransaction() const;

private:
    TTransaction Transaction_;
};

class TCommitTransactionResult : public TStatus {
public:
    TCommitTransactionResult(TStatus&& status, const std::optional<TQueryStats>& queryStats);

    //! Returns transaction statistics when collected.
    const std::optional<TQueryStats>& GetStats() const;

private:
    std::optional<TQueryStats> QueryStats_;
};

class TCreateSessionResult: public TStatus {
    friend class TSession::TImpl;
public:
    TCreateSessionResult(TStatus&& status, TSession&& session);
    //! Returns the acquired session. Throws on an unsuccessful status.
    TSession GetSession() const;

private:
    TSession Session_;
};

enum class ESessionStatus {
    Unspecified = 0,
    Ready = 1,
    Busy = 2
};

class TKeepAliveResult : public TStatus {
public:
    TKeepAliveResult(TStatus&& status, ESessionStatus sessionStatus);
    //! Returns the reported server-side session state.
    ESessionStatus GetSessionStatus() const;
private:
    ESessionStatus SessionStatus;
};

class TBulkUpsertResult : public TStatus {
public:
    explicit TBulkUpsertResult(TStatus&& status);
};

class TReadRowsResult : public TStatus {
    TResultSet ResultSet;

  public:
    explicit TReadRowsResult(TStatus&& status);
    explicit TReadRowsResult(TStatus&& status, TResultSet&& resultSet);

    //! Moves the rows from this result into a result set.
    TResultSet GetResultSet() {
        return std::move(ResultSet);
    }
};

class TExternalDataSourceDescription {
public:
    TExternalDataSourceDescription(Ydb::Table::DescribeExternalDataSourceResult&& description);

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;

    friend class NYdb::TProtoAccessor;
    const Ydb::Table::DescribeExternalDataSourceResult& GetProto() const;
};

//! Represents the result of a DescribeExternalDataSource call.
class TDescribeExternalDataSourceResult : public NScheme::TDescribePathResult {
public:
    TDescribeExternalDataSourceResult(
        TStatus&& status,
        Ydb::Table::DescribeExternalDataSourceResult&& description
    );

    TExternalDataSourceDescription GetExternalDataSourceDescription() const;

private:
    TExternalDataSourceDescription ExternalDataSourceDescription_;
};

class TExternalTableDescription {
public:
    TExternalTableDescription(Ydb::Table::DescribeExternalTableResult&& description);

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;

    friend class NYdb::TProtoAccessor;
    const Ydb::Table::DescribeExternalTableResult& GetProto() const;
};

//! Represents the result of a DescribeExternalTable call.
class TDescribeExternalTableResult : public NScheme::TDescribePathResult {
public:
    TDescribeExternalTableResult(
        TStatus&& status,
        Ydb::Table::DescribeExternalTableResult&& description
    );

    TExternalTableDescription GetExternalTableDescription() const;

private:
    TExternalTableDescription ExternalTableDescription_;
};

//! Represents system view description
class TSystemViewDescription {
public:
    TSystemViewDescription(Ydb::Table::DescribeSystemViewResult&& desc);

    // System view id
    uint64_t GetSysViewId() const;
    const std::string& GetSysViewName() const;

    // Columns info
    const std::vector<std::string>& GetPrimaryKeyColumns() const;
    std::vector<TTableColumn> GetTableColumns() const;

    // Attributes
    const std::unordered_map<std::string, std::string>& GetAttributes() const;

private:
    TSystemViewDescription();

    friend class NYdb::TProtoAccessor;
    const Ydb::Table::DescribeSystemViewResult& GetProto() const;

    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

//! Represents the result of a DescribeSystemView call.
class TDescribeSystemViewResult : public NScheme::TDescribePathResult {
public:
    TDescribeSystemViewResult(
        TStatus&& status,
        Ydb::Table::DescribeSystemViewResult&& desc
    );

    TSystemViewDescription GetSystemViewDescription() const;

private:
    TSystemViewDescription SystemViewDescription_;
};

} // namespace NTable
} // namespace NYdb
