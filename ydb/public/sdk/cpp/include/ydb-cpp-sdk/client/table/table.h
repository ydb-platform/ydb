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

//! A primary-key range endpoint with inclusive or exclusive comparison.
class TKeyBound {
public:
    //! Creates a bound that includes the supplied key.
    static TKeyBound Inclusive(const TValue& value) {
        return TKeyBound(value, true);
    }

    //! Creates a bound that excludes the supplied key.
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

//! A primary-key range. An unset endpoint leaves that side unbounded.
class TKeyRange {
public:
    TKeyRange(const std::optional<TKeyBound>& from, const std::optional<TKeyBound>& to)
        : From_(from)
        , To_(to) {}

    //! Returns the lower bound, if present.
    const std::optional<TKeyBound>& From() const {
        return From_;
    }

    //! Returns the upper bound, if present.
    const std::optional<TKeyBound>& To() const {
        return To_;
    }
private:
    std::optional<TKeyBound> From_;
    std::optional<TKeyBound> To_;
};

//! Configuration and optional current state of a sequence backing a serial column.
struct TSequenceDescription {
    struct TSetVal {
        //! Stored next value of the sequence.
        int64_t NextValue;
        //! Indicates whether the stored value has already been used.
        bool NextUsed;
    };
    //! Sequence state to apply on creation or returned by DescribeTable with WithSetVal.
    std::optional<TSetVal> SetVal;
    // Name of the sequence: serial columns use `_serial_column_<column>` by default, while
    // sequences provisioned for index columns have their own names.
    std::string Name;
    //! Lower bound of the sequence.
    std::optional<int64_t> MinValue;
    //! Upper bound of the sequence.
    std::optional<int64_t> MaxValue;
    //! Initial value of a newly created sequence.
    std::optional<int64_t> StartValue;
    //! Number of sequence values reserved at a time.
    std::optional<uint64_t> Cache;
    //! Step between successive sequence values.
    std::optional<int64_t> Increment;
    //! Allows the sequence to wrap when it reaches its limit.
    std::optional<bool> Cycle;
    //! YDB type of the sequence values.
    std::optional<TType> DataType;
};

//! Definition of a table column, including its type and optional storage settings.
struct TTableColumn {
    std::string Name;
    TType Type;
    //! Column family name. An empty name uses the default family.
    std::string Family;
    //! Explicit nullability constraint, when supplied.
    std::optional<bool> NotNull;
    //! Sequence that supplies values for a serial column.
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

//! Changes to an existing column identified by name.
struct TAlterTableColumn {
    std::string Name;
    //! Column family to move the column to. An empty name keeps the current family.
    //! Specify "default" to move the column to the default family.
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

    //! Returns the setting for automatic splitting by partition size, when specified.
    std::optional<bool> GetPartitioningBySize() const;
    //! Returns the setting for automatic partitioning by load, when specified.
    std::optional<bool> GetPartitioningByLoad() const;
    //! Returns the target partition size in MB.
    uint64_t GetPartitionSizeMb() const;
    //! Returns the lower bound for automatic partitioning.
    uint64_t GetMinPartitionsCount() const;
    //! Returns the upper bound for automatic partitioning.
    uint64_t GetMaxPartitionsCount() const;

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

struct TExplicitPartitions {
    using TSelf = TExplicitPartitions;

    //! @fn TSelf& AppendSplitPoints(const TValue& value)
    //! Appends a primary-key boundary between initial partitions.
    FLUENT_SETTING_VECTOR(TValue, SplitPoints);

    static TExplicitPartitions FromProto(const Ydb::Table::ExplicitPartitions& proto);

    void SerializeTo(Ydb::Table::ExplicitPartitions& proto) const;
};

//! Represents table read replicas settings
class TReadReplicasSettings {
public:
    enum class EMode {
        //! Creates the specified number of replicas in each availability zone.
        PerAz = 0,
        //! Creates the specified total number of replicas across availability zones.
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

//! Partitioning, replica, and metrics options for a global index implementation table.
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
    //! Initial partition count or explicit split points. An empty alternative uses server defaults.
    TUniformOrExplicitPartitions Partitions;
    std::optional<TReadReplicasSettings> ReadReplicasSettings;
    std::optional<TMetricsSettings> MetricsSettings;

    static TGlobalIndexSettings FromProto(const Ydb::Table::GlobalIndexSettings& proto);

    void SerializeTo(Ydb::Table::GlobalIndexSettings& proto) const;
};

//! Vector encoding and distance settings, with graph construction parameters for HNSW.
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

    //! Distance or similarity measure used to compare vectors.
    EMetric Metric = EMetric::Unspecified;
    //! Encoding of individual vector coordinates.
    EVectorType VectorType = EVectorType::Unspecified;
    //! Number of coordinates per vector.
    uint32_t VectorDimension = 0;
    //! Minimum partition row count for the initial HNSW graph build.
    uint64_t MinRows = DefaultMinRows;
    //! Controls the number of graph neighbors stored per node.
    uint32_t M = DefaultM;
    //! Controls the HNSW candidate search size during graph construction.
    uint32_t EfConstruction = DefaultEfConstruction;
    // Rebuild after more than this many distinct rows change since the graph snapshot.
    uint64_t DeltaRows = DefaultDeltaRows;

    static TVectorIndexSettings FromProto(const Ydb::Table::VectorIndexSettings& proto);

    void SerializeTo(Ydb::Table::VectorIndexSettings& settings) const;

    void Out(IOutputStream &o) const;
};

//! Vector settings and clustering parameters for a K-means tree index.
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
    //! Number of clusters at each branching step.
    uint32_t Clusters = 0;
    //! Number of levels in the clustering tree.
    uint32_t Levels = 0;
    //! Sets how many nearest leaf clusters can contain a vector.
    uint32_t OverlapClusters = 0;
    //! Sets the distance ratio threshold for adding a vector to additional clusters. Zero disables the threshold.
    double OverlapRatio = 0;

    // Maintain the index on table writes. Enabled when unset.
    // When false, rebuild the index to reflect table changes.
    std::optional<bool> AutoUpdate = std::nullopt;

    static TKMeansTreeSettings FromProto(const Ydb::Table::KMeansTreeSettings& proto);

    void SerializeTo(Ydb::Table::KMeansTreeSettings& settings) const;

    void Out(IOutputStream &o) const;
};

//! Vector parameters, covered columns, and implementation tables for an HNSW index.
struct THnswIndexSettings {
    TKMeansTreeSettings VectorSettings;
    std::vector<std::string> DataColumns;
    TGlobalIndexSettings LevelTableSettings;
    TGlobalIndexSettings PostingTableSettings;
    // Used only by CreatePrefixedHnswIndex.
    TGlobalIndexSettings PrefixTableSettings;
};

//! Text analysis configuration for columns of a full-text index.
struct TFulltextIndexSettings {
public:
    enum class ETokenizer {
        Unspecified = 0,
        Whitespace,
        Standard,
        Keyword,
        Alphanumeric,
    };

    //! Tokenizer and optional filters applied to the tokens of an indexed column.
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

    //! Associates analyzer settings with one indexed column.
    struct TColumnAnalyzers {
        std::optional<std::string> Column;
        std::optional<TAnalyzers> Analyzers;
    };

    //! Per-column analyzer configuration.
    std::vector<TColumnAnalyzers> Columns;

    static TFulltextIndexSettings FromProto(const Ydb::Table::FulltextIndexSettings& proto);

    void SerializeTo(Ydb::Table::FulltextIndexSettings& settings) const;

    void Out(IOutputStream& o) const;
};

//! Configures a local Bloom filter index.
//! If FalsePositiveProbability is left unset, the server applies its built-in default of 0.1.
struct TLocalBloomFilterSettings {
    std::optional<double> FalsePositiveProbability;

    static TLocalBloomFilterSettings FromProto(const Ydb::Table::LocalBloomFilterIndex& proto);
    void SerializeTo(Ydb::Table::LocalBloomFilterIndex& proto) const;
};

//! Configures a local Bloom filter over text n-grams.
//! All fields are optional. If a field is left unset, the server applies its built-in
//! defaults of NgramSize = 3, CaseSensitive = true, and FalsePositiveProbability = 0.1.
struct TLocalBloomNgramFilterSettings {
    std::optional<uint32_t> NgramSize;
    std::optional<bool> CaseSensitive;
    std::optional<double> FalsePositiveProbability;

    static TLocalBloomNgramFilterSettings FromProto(const Ydb::Table::LocalBloomNgramFilterIndex& proto);
    void SerializeTo(Ydb::Table::LocalBloomNgramFilterIndex& proto) const;
};

//! Defines an index for creation or describes an existing index returned by DescribeTable.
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
    //! Returns the index key columns in declaration order.
    const std::vector<std::string>& GetIndexColumns() const;
    //! Returns additional columns stored with the index entries.
    const std::vector<std::string>& GetDataColumns() const;
    //! Returns settings specific to the index kind, when present.
    const std::variant<std::monostate, TKMeansTreeSettings, TFulltextIndexSettings, TLocalBloomFilterSettings, TLocalBloomNgramFilterSettings>& GetIndexSettings() const;
    //! Returns the reported index size in bytes.
    uint64_t GetSizeBytes() const;
    //! Sets the requested parallelism for index building.
    void SetParallel(uint32_t parallel);

    //! Defines a synchronous global index with optional covered columns.
    static TIndexDescription CreateGlobalIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    //! Defines a global index whose updates are applied asynchronously.
    static TIndexDescription CreateGlobalAsyncIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    //! Defines a global index that enforces uniqueness of the indexed keys.
    static TIndexDescription CreateGlobalUniqueIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    //! Defines a K-means tree index on a single vector column.
    static TIndexDescription CreateVectorIndex(
        const std::string& name,
        const std::string& vectorColumn,
        const TKMeansTreeSettings& specializedIndexSettings,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& levelTableSettings = {},
        const TGlobalIndexSettings& postingTableSettings = {}
    );

    //! Defines a K-means tree index with prefix keys preceding the vector column.
    static TIndexDescription CreatePrefixedVectorIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const TKMeansTreeSettings& specializedIndexSettings,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& levelTableSettings = {},
        const TGlobalIndexSettings& postingTableSettings = {},
        const TGlobalIndexSettings& prefixTableSettings = {}
    );

    //! Defines an HNSW index on a single vector column.
    static TIndexDescription CreateHnswIndex(
        const std::string& name,
        const std::string& vectorColumn,
        const THnswIndexSettings& settings
    );

    //! Defines an HNSW index with prefix keys preceding the vector column.
    static TIndexDescription CreatePrefixedHnswIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const THnswIndexSettings& settings
    );

    //! Defines a full-text index with per-column analyzer settings.
    static TIndexDescription CreateFulltextPlainIndex(
        const std::string& name,
        const std::vector<std::string>& indexColumns,
        const TFulltextIndexSettings& specializedIndexSettings,
        const std::vector<std::string>& dataColumns = {},
        const TGlobalIndexSettings& indexTableSettings = {}
    );

    //! Defines a full-text index with relevance ranking and settings for its backing tables.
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

//! Renames an index as part of an AlterTable request.
struct TRenameIndex {
    std::string SourceName_;
    std::string DestinationName_;
    bool ReplaceDestination_ = false;
};

bool operator==(const TIndexDescription& lhs, const TIndexDescription& rhs);
bool operator!=(const TIndexDescription& lhs, const TIndexDescription& rhs);

//! Tracks the progress and outcome of a background index build.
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

    //! Returns the server-reported metadata for this operation.
    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

//! Specifies the table data to compact in an AlterTable request.
class TCompact {
public:
    TCompact(bool cascade, uint32_t maxShardsInFlight);
    TCompact();

    void SerializeTo(Ydb::Table::CompactItem& proto) const;
private:
    bool Cascade_;
    uint32_t MaxShardsInFlight_;
};

//! Tracks a background table compaction.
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

    //! Returns the server-reported metadata for this operation.
    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

//! Tracks collection of table statistics.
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

    //! Returns the server-reported metadata for this operation.
    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

//! Tracks validation and application of a NOT NULL constraint.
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

    //! Returns the server-reported metadata for this operation.
    const TMetadata& Metadata() const;
private:
    TMetadata Metadata_;
};

////////////////////////////////////////////////////////////////////////////////

//! Stores change records without compression.
struct TChangefeedCompressionNone {
    friend bool operator==(const TChangefeedCompressionNone&, const TChangefeedCompressionNone&) {
        return true;
    }
};

//! Compresses change records with Zstandard. An unset level uses the server default.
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
//! Configures change data capture and describes the state of an existing changefeed.
class TChangefeedDescription {
    friend class NYdb::TProtoAccessor;
    friend bool operator==(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs);

public:
    //! Snapshot of partition completion for the changefeed initial scan.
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
    //! Includes virtual timestamps in JSON change records. Requires EChangefeedFormat::Json.
    TChangefeedDescription& WithVirtualTimestamps();
    // Enable schema changes
    //! Includes schema change records. Requires EChangefeedFormat::Json.
    TChangefeedDescription& WithSchemaChanges();
    // Enable resolved timestamps
    //! Emits resolved timestamp messages at the requested interval. A nonzero interval requires EChangefeedFormat::Json.
    TChangefeedDescription& WithResolvedTimestamps(const TDuration& interval);
    // Customise retention period of underlying topic (24h by default).
    //! Sets the retention period of the changefeed topic. The default is 24 hours.
    TChangefeedDescription& WithRetentionPeriod(const TDuration& value);
    // Initial scan will output the current state of the table first
    //! Emits the current table contents as an initial scan.
    TChangefeedDescription& WithInitialScan();
    // Enable UserSIDs
    //! Includes user security identifiers in change records.
    TChangefeedDescription& WithUserSIDs();
    // Enable TraceIds
    //! Includes trace identifiers when available in EChangefeedFormat::Json and EChangefeedFormat::DebeziumJson records.
    TChangefeedDescription& WithTraceIds();
    // Attributes
    TChangefeedDescription& AddAttribute(const std::string& key, const std::string& value);
    TChangefeedDescription& SetAttributes(const std::unordered_map<std::string, std::string>& attrs);
    TChangefeedDescription& SetAttributes(std::unordered_map<std::string, std::string>&& attrs);
    // Value that will be emitted in the `awsRegion` field of the record in DynamoDBStreamsJson format
    //! Sets the awsRegion field for DynamoDB Streams JSON records.
    TChangefeedDescription& WithAwsRegion(const std::string& value);
    // Compress change records. Resolved timestamp messages remain uncompressed.
    // ZSTD uses level 3 when level is not specified.
    //! Selects compression for change records. Resolved timestamp messages remain uncompressed.
    TChangefeedDescription& WithCompression(TChangefeedCompression compression);
    //! Selects how change records are distributed among topic partitions. The server chooses the mode if it is not set.
    TChangefeedDescription& WithPartitioningMode(EChangefeedPartitioningMode mode);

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
    const std::optional<EChangefeedPartitioningMode>& GetPartitioningMode() const;
    //! Returns progress of the initial scan when reported by the server.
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
    std::optional<EChangefeedPartitioningMode> PartitioningMode_;
    std::optional<TInitialScanProgress> InitialScanProgress_;
};

bool operator==(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs);
bool operator!=(const TChangefeedDescription& lhs, const TChangefeedDescription& rhs);

////////////////////////////////////////////////////////////////////////////////

//! Estimated row count, storage size, and leader location for a table partition.
struct TPartitionStats {
    //! Estimated row count.
    uint64_t Rows = 0;
    //! Estimated storage size in bytes.
    uint64_t Size = 0;
    //! Leader node ID when shard node information was requested.
    uint32_t LeaderNodeId = 0;
};

//! Computes row expiration from a date or timestamp column and an expiration interval.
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

//! Computes row expiration from a numeric Unix timestamp column with an explicit unit.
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

//! Deletes rows that reach the expiration threshold of a TTL tier.
class TTtlDeleteAction {};
//! Moves rows that reach a TTL threshold to external storage.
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

//! Pairs a TTL expiration expression with the action to apply when a row expires.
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

    //! Configures TTL with explicit age thresholds and actions.
    explicit TTtlSettings(const std::vector<TTtlTierSettings>& tiers);

    //! Creates a single deletion tier based on a date or timestamp column.
    explicit TTtlSettings(const std::string& columnName, const TDuration& expireAfter);
    const TDateTypeColumnModeSettings& GetDateTypeColumn() const;
    explicit TTtlSettings(const Ydb::Table::DateTypeColumnModeSettings& mode, uint32_t runIntervalSeconds);

    //! Creates a single deletion tier based on a numeric Unix timestamp.
    explicit TTtlSettings(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter);
    const TValueSinceUnixEpochModeSettings& GetValueSinceUnixEpoch() const;
    explicit TTtlSettings(const Ydb::Table::ValueSinceUnixEpochModeSettings& mode, uint32_t runIntervalSeconds);

    static std::optional<TTtlSettings> FromProto(const Ydb::Table::TtlSettings& proto);
    void SerializeTo(Ydb::Table::TtlSettings& proto) const;
    EMode GetMode() const;

    //! Sets the interval between TTL runs.
    TTtlSettings& SetRunInterval(const TDuration& value);
    const TDuration& GetRunInterval() const;

    //! Returns the configured TTL tiers.
    const std::vector<TTtlTierSettings>& GetTiers() const;

private:
    std::vector<TTtlTierSettings> Tiers_;
    TDuration RunInterval_ = TDuration::Zero();
};

//! Represents replacing or dropping the TTL configuration of an existing table.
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

    //! Requests removal of the current TTL configuration.
    static TAlterTtlSettings Drop() {
        return TAlterTtlSettings();
    }

    template <typename... Args>
    //! Requests replacement with the supplied TTL configuration.
    static TAlterTtlSettings Set(Args&&... args) {
        return TAlterTtlSettings(std::forward<Args>(args)...);
    }

    EAction GetAction() const;
    //! Returns the replacement settings. Requires EAction::Set.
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

    //! Returns the storage media for the first tablet commit log channel, if configured.
    std::optional<std::string> GetTabletCommitLog0() const;
    //! Returns the storage media for the second tablet commit log channel, if configured.
    std::optional<std::string> GetTabletCommitLog1() const;
    //! Returns the media used for external data, if configured.
    std::optional<std::string> GetExternal() const;
    //! Returns the external blob setting, if present.
    std::optional<bool> GetStoreExternalBlobs() const;
    //! Returns the number of external data channels, if configured.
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
    //! Returns the storage media for the family, if configured.
    std::optional<std::string> GetData() const;
    //! Returns the compression codec, if specified.
    std::optional<EColumnFamilyCompression> GetCompression() const;
    //! Returns the compression level override, if specified.
    std::optional<std::int32_t> GetCompressionLevel() const;
    //! Returns the cache policy override, if specified.
    std::optional<EColumnFamilyCacheMode> GetCacheMode() const;
    std::optional<bool> GetKeepInMemory() const;

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

//! Selects row-oriented or column-oriented table storage.
enum class EStoreType {
    Row = 0,
    Column = 1
};

//! Selects the kind of statistic to collect across a group of columns.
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
    //! Returns the columns for which these statistics are collected.
    const std::vector<std::string>& GetColumns() const;
    //! Returns the statistic types configured for the column group.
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

    //! Returns the primary-key columns in key order.
    const std::vector<std::string>& GetPrimaryKeyColumns() const;
    //! Returns legacy column definitions containing the name and type.
    //! @deprecated Use GetTableColumns() for full column metadata.
    std::vector<TColumn> GetColumns() const;
    //! Returns column types, families, nullability, and sequence metadata.
    std::vector<TTableColumn> GetTableColumns() const;
    //! Returns the table indexes and their reported settings.
    std::vector<TIndexDescription> GetIndexDescriptions() const;
    //! Returns configured multi-column statistics.
    std::vector<TMultiColumnStatisticsDescription> GetMultiColumnStatisticsDescriptions() const;
    //! Returns changefeeds defined for the table.
    std::vector<TChangefeedDescription> GetChangefeedDescriptions() const;
    //! Returns the TTL and tiering configuration, if present.
    std::optional<TTtlSettings> GetTtlSettings() const;
    //! Always returns an empty optional.
    //! @deprecated Use GetTtlSettings() to retrieve TTL and tiering settings.
    std::optional<std::string> GetTiering() const;
    EStoreType GetStoreType() const;

    //! @deprecated Use TDescribeTableResult::GetEntry() to retrieve the table owner.
    const std::string& GetOwner() const;
    //! Returns permissions assigned directly to the table.
    const std::vector<NScheme::TPermissions>& GetPermissions() const;
    //! Returns permissions effective on the table, including inherited permissions.
    const std::vector<NScheme::TPermissions>& GetEffectivePermissions() const;
    //! Returns whether the table blocks permission inheritance.
    bool GetInterruptInheritance() const;

    //! Returns partition key ranges when WithKeyShardBoundary was requested.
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
    //! Returns per-partition statistics when table and partition statistics were requested.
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

//! Builds storage settings for table creation or alteration.
class TStorageSettingsBuilder {
public:
    TStorageSettingsBuilder();
    ~TStorageSettingsBuilder();

    //! Selects the storage media for the first tablet commit log channel.
    TStorageSettingsBuilder& SetTabletCommitLog0(const std::string& media);
    //! Selects the storage media for the second tablet commit log channel.
    TStorageSettingsBuilder& SetTabletCommitLog1(const std::string& media);
    //! Selects the storage media for external data.
    TStorageSettingsBuilder& SetExternal(const std::string& media);
    //! Controls whether to store large blobs externally.
    TStorageSettingsBuilder& SetStoreExternalBlobs(bool enabled);
    //! Sets the number of external data channels.
    TStorageSettingsBuilder& SetExternalDataChannelsCount(uint32_t count);

    //! Returns the configured storage settings.
    TStorageSettings Build() const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

//! Builds automatic partitioning settings.
class TPartitioningSettingsBuilder {
public:
    TPartitioningSettingsBuilder();
    ~TPartitioningSettingsBuilder();

    //! Controls automatic partitioning based on partition size.
    TPartitioningSettingsBuilder& SetPartitioningBySize(bool enabled);
    //! Controls automatic partitioning based on load.
    TPartitioningSettingsBuilder& SetPartitioningByLoad(bool enabled);
    //! Sets the target partition size in MB.
    TPartitioningSettingsBuilder& SetPartitionSizeMb(uint64_t sizeMb);
    //! Sets the minimum partition count for automatic partitioning.
    TPartitioningSettingsBuilder& SetMinPartitionsCount(uint64_t count);
    //! Sets the maximum partition count for automatic partitioning.
    TPartitioningSettingsBuilder& SetMaxPartitionsCount(uint64_t count);

    //! Returns the configured partitioning settings.
    TPartitioningSettings Build() const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

//! Builds the storage and compression settings of a named column family.
class TColumnFamilyBuilder {
public:
    explicit TColumnFamilyBuilder(const std::string& name);
    ~TColumnFamilyBuilder();

    //! Selects the storage media for the column family data.
    TColumnFamilyBuilder& SetData(const std::string& media);
    //! Selects the column family compression codec.
    TColumnFamilyBuilder& SetCompression(EColumnFamilyCompression compression);
    //! Sets the level used by the selected compression codec.
    TColumnFamilyBuilder& SetCompressionLevel(std::int32_t level);
    //! Selects the column family cache policy.
    TColumnFamilyBuilder& SetCacheMode(EColumnFamilyCacheMode cacheMode);
    //! Controls whether to keep column family data in memory.
    TColumnFamilyBuilder& SetKeepInMemory(bool enabled);

    //! Returns the configured column family.
    TColumnFamilyDescription Build() const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

////////////////////////////////////////////////////////////////////////////////

//! Configures storage settings within a table creation builder.
class TTableStorageSettingsBuilder {
public:
    explicit TTableStorageSettingsBuilder(TTableBuilder& parent)
        : Parent_(parent)
    { }

    //! @copydoc TStorageSettingsBuilder::SetTabletCommitLog0
    TTableStorageSettingsBuilder& SetTabletCommitLog0(const std::string& media) {
        Builder_.SetTabletCommitLog0(media);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetTabletCommitLog1
    TTableStorageSettingsBuilder& SetTabletCommitLog1(const std::string& media) {
        Builder_.SetTabletCommitLog1(media);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetExternal
    TTableStorageSettingsBuilder& SetExternal(const std::string& media) {
        Builder_.SetExternal(media);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetStoreExternalBlobs
    TTableStorageSettingsBuilder& SetStoreExternalBlobs(bool enabled) {
        Builder_.SetStoreExternalBlobs(enabled);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetExternalDataChannelsCount
    TTableStorageSettingsBuilder& SetExternalDataChannelsCount(uint32_t count) {
        Builder_.SetExternalDataChannelsCount(count);
        return *this;
    }

    //! Applies these settings to the table and returns the parent builder.
    TTableBuilder& EndStorageSettings();

private:
    TTableBuilder& Parent_;
    TStorageSettingsBuilder Builder_;
};

//! Configures one column family within a table creation builder.
class TTableColumnFamilyBuilder {
public:
    TTableColumnFamilyBuilder(TTableBuilder& parent, const std::string& name)
        : Parent_(parent)
        , Builder_(name)
    { }

    //! @copydoc TColumnFamilyBuilder::SetData
    TTableColumnFamilyBuilder& SetData(const std::string& media) {
        Builder_.SetData(media);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetCompression
    TTableColumnFamilyBuilder& SetCompression(EColumnFamilyCompression compression) {
        Builder_.SetCompression(compression);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetCompressionLevel
    TTableColumnFamilyBuilder& SetCompressionLevel(std::int32_t level) {
        Builder_.SetCompressionLevel(level);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetCacheMode
    TTableColumnFamilyBuilder& SetCacheMode(EColumnFamilyCacheMode cacheMode) {
        Builder_.SetCacheMode(cacheMode);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetKeepInMemory
    TTableColumnFamilyBuilder& SetKeepInMemory(bool enabled) {
        Builder_.SetKeepInMemory(enabled);
        return *this;
    }

    //! Adds the column family and returns the parent builder.
    TTableBuilder& EndColumnFamily();

private:
    TTableBuilder& Parent_;
    TColumnFamilyBuilder Builder_;
};

//! Configures automatic partitioning within a table creation builder.
class TTablePartitioningSettingsBuilder {
public:
    explicit TTablePartitioningSettingsBuilder(TTableBuilder& parent)
        : Parent_(parent)
    { }

    //! @copydoc TPartitioningSettingsBuilder::SetPartitioningBySize
    TTablePartitioningSettingsBuilder& SetPartitioningBySize(bool enabled) {
        Builder_.SetPartitioningBySize(enabled);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetPartitioningByLoad
    TTablePartitioningSettingsBuilder& SetPartitioningByLoad(bool enabled) {
        Builder_.SetPartitioningByLoad(enabled);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetPartitionSizeMb
    TTablePartitioningSettingsBuilder& SetPartitionSizeMb(uint64_t sizeMb) {
        Builder_.SetPartitionSizeMb(sizeMb);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetMinPartitionsCount
    TTablePartitioningSettingsBuilder& SetMinPartitionsCount(uint64_t count) {
        Builder_.SetMinPartitionsCount(count);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetMaxPartitionsCount
    TTablePartitioningSettingsBuilder& SetMaxPartitionsCount(uint64_t count) {
        Builder_.SetMaxPartitionsCount(count);
        return *this;
    }

    //! Applies these settings to the table and returns the parent builder.
    TTableBuilder& EndPartitioningSettings();

private:
    TTableBuilder& Parent_;
    TPartitioningSettingsBuilder Builder_;
};

////////////////////////////////////////////////////////////////////////////////

//! Builds the schema and settings passed to TSession::CreateTable().
class TTableBuilder {
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

public:
    TTableBuilder() = default;

    //! Selects row-oriented or column-oriented storage.
    TTableBuilder& SetStoreType(EStoreType type);

    //! Adds a column that can contain NULL values. An empty family uses the default.
    TTableBuilder& AddNullableColumn(const std::string& name, const EPrimitiveType& type, const std::string& family = std::string());
    //! Adds a column that can contain NULL values. An empty family uses the default.
    TTableBuilder& AddNullableColumn(const std::string& name, const TDecimalType& type, const std::string& family = std::string());
    //! Adds a column that can contain NULL values. An empty family uses the default.
    TTableBuilder& AddNullableColumn(const std::string& name, const TPgType& type, const std::string& family = std::string());
    //! Adds a column with a NOT NULL constraint. An empty family uses the default.
    TTableBuilder& AddNonNullableColumn(const std::string& name, const EPrimitiveType& type, const std::string& family = std::string());
    //! Adds a column with a NOT NULL constraint. An empty family uses the default.
    TTableBuilder& AddNonNullableColumn(const std::string& name, const TDecimalType& type, const std::string& family = std::string());
    //! Adds a column with a NOT NULL constraint. An empty family uses the default.
    TTableBuilder& AddNonNullableColumn(const std::string& name, const TPgType& type, const std::string& family = std::string());
    //! Sets the primary-key columns in key order.
    TTableBuilder& SetPrimaryKeyColumns(const std::vector<std::string>& primaryKeyColumns);
    //! Sets a single-column primary key.
    TTableBuilder& SetPrimaryKeyColumn(const std::string& primaryKeyColumn);
    //! Adds a sequence-backed column using the supplied sequence settings.
    TTableBuilder& AddSerialColumn(const std::string& name, const EPrimitiveType& type, TSequenceDescription sequenceDescription, const std::string& family = std::string());

    // common
    //! Adds a secondary index. Overloads without an index type or description use a synchronous index.
    TTableBuilder& AddSecondaryIndex(const TIndexDescription& indexDescription);
    //! Adds a secondary index. Overloads without an index type or description use a synchronous index.
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    //! Adds a secondary index. Overloads without an index type or description use a synchronous index.
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::vector<std::string>& indexColumns);
    //! Adds a secondary index. Overloads without an index type or description use a synchronous index.
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, EIndexType type, const std::string& indexColumn);

    // sync
    //! Adds a synchronous global index with optional covered columns.
    TTableBuilder& AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    //! Adds a synchronous global index with optional covered columns.
    TTableBuilder& AddSyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    //! Adds a synchronous global index with optional covered columns.
    TTableBuilder& AddSyncSecondaryIndex(const std::string& indexName, const std::string& indexColumn);

    // async
    //! Adds an asynchronous global index with optional covered columns.
    TTableBuilder& AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    //! Adds an asynchronous global index with optional covered columns.
    TTableBuilder& AddAsyncSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    //! Adds an asynchronous global index with optional covered columns.
    TTableBuilder& AddAsyncSecondaryIndex(const std::string& indexName, const std::string& indexColumn);

    // unique
    //! Adds a synchronous global index that enforces unique keys.
    TTableBuilder& AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    //! Adds a synchronous global index that enforces unique keys.
    TTableBuilder& AddUniqueSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);

    // vector KMeansTree
    //! Adds a K-means tree vector index. The vector column follows any prefix columns.
    TTableBuilder& AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings);
    //! Adds a K-means tree vector index. The vector column follows any prefix columns.
    TTableBuilder& AddVectorKMeansTreeIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings);
    //! Adds an HNSW vector index. The vector column follows any prefix columns.
    TTableBuilder& AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TKMeansTreeSettings& indexSettings);
    //! Adds an HNSW vector index. The vector column follows any prefix columns.
    TTableBuilder& AddHnswIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TKMeansTreeSettings& indexSettings);

    // fulltext
    //! Adds a full-text index with the supplied analyzer configuration.
    TTableBuilder& AddFulltextIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings);
    //! Adds a full-text index with the supplied analyzer configuration.
    TTableBuilder& AddFulltextIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings);
    //! Adds a full-text index that supports relevance ranking.
    TTableBuilder& AddFulltextRelevanceIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const TFulltextIndexSettings& indexSettings);
    //! Adds a full-text index that supports relevance ranking.
    TTableBuilder& AddFulltextRelevanceIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns, const TFulltextIndexSettings& indexSettings);

    // default
    //! Adds a secondary index. Overloads without an index type or description use a synchronous index.
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns, const std::vector<std::string>& dataColumns);
    //! Adds a secondary index. Overloads without an index type or description use a synchronous index.
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, const std::vector<std::string>& indexColumns);
    //! Adds a secondary index. Overloads without an index type or description use a synchronous index.
    TTableBuilder& AddSecondaryIndex(const std::string& indexName, const std::string& indexColumn);

    // multi-column statistics
    //! Adds statistics to collect across a group of columns.
    TTableBuilder& AddMultiColumnStatistics(const TMultiColumnStatisticsDescription& statisticsDescription);

    //! Sets the row expiration policy.
    TTableBuilder& SetTtlSettings(TTtlSettings&& settings);
    //! Sets the row expiration policy.
    TTableBuilder& SetTtlSettings(const TTtlSettings& settings);
    //! Sets the row expiration policy.
    TTableBuilder& SetTtlSettings(const std::string& columnName, const TDuration& expireAfter = TDuration::Zero());
    //! Sets the row expiration policy.
    TTableBuilder& SetTtlSettings(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter = TDuration::Zero());

    //! Sets the storage media and external blob configuration.
    TTableBuilder& SetStorageSettings(const TStorageSettings& settings);

    //! Adds a named column family.
    TTableBuilder& AddColumnFamily(const TColumnFamilyDescription& desc);

    //! Sets one table attribute.
    TTableBuilder& AddAttribute(const std::string& key, const std::string& value);
    //! Replaces the table attributes.
    TTableBuilder& SetAttributes(const std::unordered_map<std::string, std::string>& attrs);
    //! Replaces the table attributes.
    TTableBuilder& SetAttributes(std::unordered_map<std::string, std::string>&& attrs);

    //! Selects a named compaction policy.
    TTableBuilder& SetCompactionPolicy(const std::string& name);

    // UniformPartitions and PartitionAtKeys are mutually exclusive
    //! Creates the specified number of evenly spaced initial partitions. Use with a compatible numeric primary key.
    TTableBuilder& SetUniformPartitions(uint64_t partitionsCount);
    //! Creates initial partitions using the supplied primary-key split points.
    TTableBuilder& SetPartitionAtKeys(const TExplicitPartitions& keys);

    //! Configures automatic partitioning.
    TTableBuilder& SetPartitioningSettings(const TPartitioningSettings& settings);

    //! Enables or disables the primary-key Bloom filter.
    TTableBuilder& SetKeyBloomFilter(bool enabled);

    //! Sets the placement mode and count of read replicas.
    TTableBuilder& SetReadReplicasSettings(TReadReplicasSettings::EMode mode, uint64_t readReplicasCount);

    /**
     * Set the metrics configuration for the given table.
     *
     * @param[in] metricsLevel The metrics level
     *
     * @return The instance of the builder itself
     */
    TTableBuilder& SetMetricsSettings(TMetricsSettings::EMetricsLevel metricsLevel);

    //! Starts configuring the table storage media and external blobs.
    TTableStorageSettingsBuilder BeginStorageSettings() {
        return TTableStorageSettingsBuilder(*this);
    }

    //! Starts configuring a column family with the supplied name.
    TTableColumnFamilyBuilder BeginColumnFamily(const std::string& name) {
        return TTableColumnFamilyBuilder(*this, name);
    }

    //! Starts configuring automatic partitioning.
    TTablePartitioningSettingsBuilder BeginPartitioningSettings() {
        return TTablePartitioningSettingsBuilder(*this);
    }

    //! Returns the table description for TSession::CreateTable().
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

//! Source and destination for an entry in TSession::CopyTables().
class TCopyItem {
public:
    TCopyItem(const std::string& source, const std::string& destination);

    const std::string& SourcePath() const;
    const std::string& DestinationPath() const;

    //! Copies the table without its secondary indexes.
    TCopyItem& SetOmitIndexes();
    //! Returns whether the copy will omit secondary indexes.
    bool OmitIndexes() const;

    void Out(IOutputStream& out) const;

private:
    std::string Source_;
    std::string Destination_;
    bool OmitIndexes_;
};

////////////////////////////////////////////////////////////////////////////////

//! Source and destination for an entry in TSession::RenameTables().
class TRenameItem {
public:
    TRenameItem(const std::string& source, const std::string& destination);

    const std::string& SourcePath() const;
    const std::string& DestinationPath() const;

    //! Allows the rename to replace an existing destination table.
    TRenameItem& SetReplaceDestination();
    //! Returns whether the rename may replace the destination.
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

    //! @fn TSelf& MaxActiveSessions(const uint32_t& value)
    //! Sets the maximum number of sessions callers can hold from the pool. Zero means unlimited.
    FLUENT_SETTING_DEFAULT(uint32_t, MaxActiveSessions, 50);

    //! @fn TSelf& RetryLimit(const uint32_t& value)
    //! Sets the retry limit for creating a pooled session after a retryable failure.
    FLUENT_SETTING_DEFAULT(uint32_t, RetryLimit, 5);

    //! @fn TSelf& KeepAliveIdleThreshold(const TDuration& value)
    //! Sets how long a pooled session may stay idle before it needs a keep-alive request.
    FLUENT_SETTING_DEFAULT(TDuration, KeepAliveIdleThreshold, TDuration::Minutes(5));

    //! @fn TSelf& CloseIdleThreshold(const TDuration& value)
    //! Sets how long a pooled session may stay idle before it is eligible for eviction.
    FLUENT_SETTING_DEFAULT(TDuration, CloseIdleThreshold, TDuration::Minutes(1));

    //! @fn TSelf& MinPoolSize(const uint32_t& value)
    //! Sets the minimum pool size protected from idle eviction by CloseIdleThreshold.
    FLUENT_SETTING_DEFAULT(uint32_t, MinPoolSize, 10);
};

//! Settings for a Table Service client and its session pool.
struct TClientSettings : public TCommonClientSettingsBase<TClientSettings> {
    using TSelf = TClientSettings;
    using TSessionPoolSettings = TSessionPoolSettings;

    //! @fn TSelf& UseQueryCache(const bool& value)
    //! Enables the per-session cache that maps query text to prepared query IDs.
    //! The default uses the server-side query cache.
    FLUENT_SETTING_DEFAULT(bool, UseQueryCache, false);

    //! @fn TSelf& QueryCacheSize(const uint32_t& value)
    //! Sets the maximum number of entries in each session's client-side query cache.
    FLUENT_SETTING_DEFAULT(uint32_t, QueryCacheSize, 1000);

    //! @fn TSelf& KeepDataQueryText(const bool& value)
    //! Retains the original text in prepared query handles.
    FLUENT_SETTING_DEFAULT(bool, KeepDataQueryText, true);

    //! @fn TSelf& MinSessionCV(const uint32_t& value)
    //! Sets the session-count coefficient of variation across hosts, as a percentage,
    //! above which the client starts balancing sessions. Zero disables this check.
    FLUENT_SETTING_DEFAULT(uint32_t, MinSessionCV, 20);

    //! @fn TSelf& AllowRequestMigration(const bool& value)
    //! Uses the original query text as the prepared-query cache key when true and its SHA-256 hash when false.
    FLUENT_SETTING_DEFAULT(bool, AllowRequestMigration, true);

    //! @fn TSelf& SessionPoolSettings(const TSessionPoolSettings& value)
    //! Configures the Table Service session pool.
    FLUENT_SETTING(TSessionPoolSettings, SessionPoolSettings);

    //! @fn TSelf& PoolName(const std::string& value)
    //! Sets the value of the ydb.table.session.pool.name OpenTelemetry tag.
    //! An empty value uses "<database>@<endpoint>".
    FLUENT_SETTING(std::string, PoolName);

    //! @fn TSelf& RetrySettings(const TRetryOperationSettings& value)
    //! Sets the default retry policy for BulkUpsert and ReadRows.
    FLUENT_SETTING_DEFAULT(TRetryOperationSettings, RetrySettings, TRetryOperationSettings());
};

//! Settings for writing a batch of rows with TTableClient::BulkUpsert().
struct TBulkUpsertSettings : public TOperationRequestSettings<TBulkUpsertSettings> {
    //! @fn TSelf& FormatSettings(const std::string& value)
    //! Sets serialized Ydb::Formats::CsvSettings for CSV input. An empty value uses the format defaults.
    FLUENT_SETTING_DEFAULT(std::string, FormatSettings, "");

    //! @fn TSelf& RetrySettings(const std::optional<TRetryOperationSettings>& value)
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
    //! @fn TSelf& RetrySettings(const std::optional<TRetryOperationSettings>& value)
    //! Overrides the client's default retry policy for this request.
    FLUENT_SETTING_OPTIONAL(TRetryOperationSettings, RetrySettings);
};

//! Settings for streaming a legacy scan query.
struct TStreamExecScanQuerySettings : public TRequestSettings<TStreamExecScanQuerySettings> {
    //! @fn TSelf& Explain(const bool& value)
    //! Requests the query plan without executing the query.
    FLUENT_SETTING_DEFAULT(bool, Explain, false);

    //! @fn TSelf& CollectQueryStats(const ECollectQueryStatsMode& value)
    //! Selects the level of runtime query statistics to collect.
    FLUENT_SETTING_DEFAULT(ECollectQueryStatsMode, CollectQueryStats, ECollectQueryStatsMode::None);

    //! @fn TSelf& CollectFullDiagnostics(const bool& value)
    //! Current servers ignore this legacy flag and select diagnostics by execution mode and statistics level.
    //! @deprecated For query execution, set CollectQueryStats to Full or Profile and read TQueryStats::GetMeta().
    FLUENT_SETTING_DEFAULT(bool, CollectFullDiagnostics, false);
};

//! Specifies the input encoding for a serialized BulkUpsert batch.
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

    //! Returns the maximum number of active sessions callers may hold from the pool. Zero means unlimited.
    int64_t GetActiveSessionsLimit() const;

    //! Returns the number of idle sessions currently available in the pool.
    int64_t GetCurrentPoolSize() const;

    //! Returns whether the current thread is running a retry callback.
    bool GetInRetryOperationContext() const;

    //! Sets the thread-local flag used by SDK retry wrappers to suppress nested retries.
    void SetInRetryOperationContext(bool value);

    //! Returns new table builder
    TTableBuilder GetTableBuilder();

    //! Returns new params builder
    TParamsBuilder GetParamsBuilder() const;

    //! Returns new type builder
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

    //! Stop all client internal routines, drain session pools
    //! Sessions returned to the session pool after this call will be closed
    //! Using the client after call this method causes UB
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

    //! Reads rows from a row-oriented table by primary key without a transaction.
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

    //! @fn TSelf& AllowInconsistentReads(const bool& value)
    //! Allows reads within an online read-only transaction to use different snapshots.
    FLUENT_SETTING_DEFAULT(bool, AllowInconsistentReads, false);
};


class TTxSettings {
    friend class TTableClient;

public:
    using TSelf = TTxSettings;

    TTxSettings()
        : Mode_(TS_SERIALIZABLE_RW) {}

    //! Selects a serializable read-write transaction.
    static TTxSettings SerializableRW() {
        return TTxSettings(TS_SERIALIZABLE_RW);
    }

    //! Selects an online read-only transaction with configurable read consistency.
    static TTxSettings OnlineRO(const TTxOnlineSettings& settings = TTxOnlineSettings()) {
        return TTxSettings(TS_ONLINE_RO).OnlineSettings(settings);
    }

    //! Selects a read-only transaction that can use a stale snapshot.
    static TTxSettings StaleRO() {
        return TTxSettings(TS_STALE_RO);
    }

    //! Selects a read-only transaction using a consistent snapshot.
    static TTxSettings SnapshotRO() {
        return TTxSettings(TS_SNAPSHOT_RO);
    }

    //! Selects a read-write transaction with snapshot isolation.
    static TTxSettings SnapshotRW() {
        return TTxSettings(TS_SNAPSHOT_RW);
    }

    //! Selects a read-write transaction with strict serializability.
    //! Requires the server setting TableServiceConfig.EnableStrictSerializableIsolation, which defaults to false.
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

    //! @fn TSelf& OnlineSettings(const TTxOnlineSettings& value)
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

    //! @fn TSelf& Name(const std::optional<std::string>& value)
    //! Sets the name of the column family to configure.
    FLUENT_SETTING_OPTIONAL(std::string, Name);

    //! @fn TSelf& Data(const std::optional<std::string>& value)
    //! Sets the storage pool kind for column data.
    FLUENT_SETTING_OPTIONAL(std::string, Data);

    //! @fn TSelf& External(const std::optional<std::string>& value)
    //! Sets the storage pool kind for external data.
    FLUENT_SETTING_OPTIONAL(std::string, External);

    //! @fn TSelf& KeepInMemory(const std::optional<bool>& value)
    //! Requests that the column family's data be kept in memory.
    FLUENT_SETTING_OPTIONAL(bool, KeepInMemory);

    //! @fn TSelf& Compressed(const std::optional<bool>& value)
    //! Enables compression for the column family.
    FLUENT_SETTING_OPTIONAL(bool, Compressed);
};

struct TStoragePolicy {
    using TSelf = TStoragePolicy;

    //! @fn TSelf& PresetName(const std::optional<std::string>& value)
    //! Selects a named storage policy preset.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! @fn TSelf& SysLog(const std::optional<std::string>& value)
    //! Sets the storage pool kind for the system log.
    FLUENT_SETTING_OPTIONAL(std::string, SysLog);

    //! @fn TSelf& Log(const std::optional<std::string>& value)
    //! Sets the storage pool kind for the log.
    FLUENT_SETTING_OPTIONAL(std::string, Log);

    //! @fn TSelf& Data(const std::optional<std::string>& value)
    //! Sets the storage pool kind for table data.
    FLUENT_SETTING_OPTIONAL(std::string, Data);

    //! @fn TSelf& External(const std::optional<std::string>& value)
    //! Sets the storage pool kind for external data.
    FLUENT_SETTING_OPTIONAL(std::string, External);

    //! @fn TSelf& AppendColumnFamilies(const TColumnFamilyPolicy& value)
    //! Appends a storage policy for a column family.
    FLUENT_SETTING_VECTOR(TColumnFamilyPolicy, ColumnFamilies);
};

struct TPartitioningPolicy {
    using TSelf = TPartitioningPolicy;

    //! @fn TSelf& PresetName(const std::optional<std::string>& value)
    //! Selects a named partitioning policy preset.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! @fn TSelf& AutoPartitioning(const std::optional<EAutoPartitioningPolicy>& value)
    //! Selects whether partitions can split automatically or both split and merge.
    FLUENT_SETTING_OPTIONAL(EAutoPartitioningPolicy, AutoPartitioning);

    //! @fn TSelf& UniformPartitions(const std::optional<uint64_t>& value)
    //! Initializes the table with the given number of evenly spaced partitions.
    //! Requires the leading primary-key column to be Uint32 or Uint64.
    FLUENT_SETTING_OPTIONAL(uint64_t, UniformPartitions);

    //! @fn TSelf& ExplicitPartitions(const std::optional<TExplicitPartitions>& value)
    //! Initializes partitions using explicit primary-key boundaries. Use instead of UniformPartitions.
    FLUENT_SETTING_OPTIONAL(TExplicitPartitions, ExplicitPartitions);
};

struct TReplicationPolicy {
    using TSelf = TReplicationPolicy;

    //! @fn TSelf& PresetName(const std::optional<std::string>& value)
    //! Selects a named replication policy preset.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! @fn TSelf& ReplicasCount(const std::optional<uint32_t>& value)
    //! Sets the number of read-only replicas. Zero uses the preset's count.
    FLUENT_SETTING_OPTIONAL(uint32_t, ReplicasCount);

    //! @fn TSelf& CreatePerAvailabilityZone(const std::optional<bool>& value)
    //! Creates the requested number of replicas in each availability zone.
    FLUENT_SETTING_OPTIONAL(bool, CreatePerAvailabilityZone);

    //! @fn TSelf& AllowPromotion(const std::optional<bool>& value)
    //! Allows a read-only replica to be promoted to leader.
    FLUENT_SETTING_OPTIONAL(bool, AllowPromotion);
};

////////////////////////////////////////////////////////////////////////////////

//! Selects a table profile and overrides individual policies when creating a table.
struct TCreateTableSettings : public TOperationRequestSettings<TCreateTableSettings> {
    using TSelf = TCreateTableSettings;

    //! @fn TSelf& PresetName(const std::optional<std::string>& value)
    //! Selects a named table profile.
    FLUENT_SETTING_OPTIONAL(std::string, PresetName);

    //! @fn TSelf& ExecutionPolicy(const std::optional<std::string>& value)
    //! Selects a named execution policy.
    FLUENT_SETTING_OPTIONAL(std::string, ExecutionPolicy);

    //! @fn TSelf& CompactionPolicy(const std::optional<std::string>& value)
    //! Selects a named compaction policy.
    FLUENT_SETTING_OPTIONAL(std::string, CompactionPolicy);

    //! @fn TSelf& PartitioningPolicy(const std::optional<TPartitioningPolicy>& value)
    //! Overrides the profile's partitioning policy.
    FLUENT_SETTING_OPTIONAL(TPartitioningPolicy, PartitioningPolicy);

    //! @fn TSelf& StoragePolicy(const std::optional<TStoragePolicy>& value)
    //! Overrides the profile's storage policy.
    FLUENT_SETTING_OPTIONAL(TStoragePolicy, StoragePolicy);

    //! @fn TSelf& ReplicationPolicy(const std::optional<TReplicationPolicy>& value)
    //! Overrides the profile's replication policy.
    FLUENT_SETTING_OPTIONAL(TReplicationPolicy, ReplicationPolicy);
};

////////////////////////////////////////////////////////////////////////////////

//! Request settings for dropping a table.
struct TDropTableSettings : public TOperationRequestSettings<TDropTableSettings> {
    using TOperationRequestSettings<TDropTableSettings>::TOperationRequestSettings;
};

////////////////////////////////////////////////////////////////////////////////

//! Configures storage changes in an AlterTable request.
class TAlterStorageSettingsBuilder {
public:
    explicit TAlterStorageSettingsBuilder(TAlterTableSettings& parent)
        : Parent_(parent)
    { }

    //! @copydoc TStorageSettingsBuilder::SetTabletCommitLog0
    TAlterStorageSettingsBuilder& SetTabletCommitLog0(const std::string& media) {
        Builder_.SetTabletCommitLog0(media);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetTabletCommitLog1
    TAlterStorageSettingsBuilder& SetTabletCommitLog1(const std::string& media) {
        Builder_.SetTabletCommitLog1(media);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetExternal
    TAlterStorageSettingsBuilder& SetExternal(const std::string& media) {
        Builder_.SetExternal(media);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetStoreExternalBlobs
    TAlterStorageSettingsBuilder& SetStoreExternalBlobs(bool enabled) {
        Builder_.SetStoreExternalBlobs(enabled);
        return *this;
    }

    //! @copydoc TStorageSettingsBuilder::SetExternalDataChannelsCount
    TAlterStorageSettingsBuilder& SetExternalDataChannelsCount(uint32_t count) {
        Builder_.SetExternalDataChannelsCount(count);
        return *this;
    }

    //! Adds the storage changes to the parent request settings.
    TAlterTableSettings& EndAlterStorageSettings();

private:
    TAlterTableSettings& Parent_;
    TStorageSettingsBuilder Builder_;
};

//! Configures creation or alteration of a column family in an AlterTable request.
class TAlterColumnFamilyBuilder {
public:
    TAlterColumnFamilyBuilder(TAlterTableSettings& parent, const std::string& name)
        : Parent_(parent)
        , Builder_(name)
    { }

    //! @copydoc TColumnFamilyBuilder::SetData
    TAlterColumnFamilyBuilder& SetData(const std::string& media) {
        Builder_.SetData(media);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetCompression
    TAlterColumnFamilyBuilder& SetCompression(EColumnFamilyCompression compression) {
        Builder_.SetCompression(compression);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetCompressionLevel
    TAlterColumnFamilyBuilder& SetCompressionLevel(std::int32_t level) {
        Builder_.SetCompressionLevel(level);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetCacheMode
    TAlterColumnFamilyBuilder& SetCacheMode(EColumnFamilyCacheMode cacheMode) {
        Builder_.SetCacheMode(cacheMode);
        return *this;
    }

    //! @copydoc TColumnFamilyBuilder::SetKeepInMemory
    TAlterColumnFamilyBuilder& SetKeepInMemory(bool enabled) {
        Builder_.SetKeepInMemory(enabled);
        return *this;
    }

    //! Adds a new column family to the parent request settings.
    TAlterTableSettings& EndAddColumnFamily();
    //! Adds changes to an existing column family to the parent request settings.
    TAlterTableSettings& EndAlterColumnFamily();

private:
    TAlterTableSettings& Parent_;
    TColumnFamilyBuilder Builder_;
};

//! Builds a TTL change in an AlterTable request.
class TAlterTtlSettingsBuilder {
    using EUnit = TValueSinceUnixEpochModeSettings::EUnit;

public:
    TAlterTtlSettingsBuilder(TAlterTableSettings& parent);

    //! Requests deletion of the TTL configuration.
    TAlterTtlSettingsBuilder& Drop();
    //! Supplies the replacement TTL configuration.
    TAlterTtlSettingsBuilder& Set(TTtlSettings&& settings);
    //! Supplies the replacement TTL configuration.
    TAlterTtlSettingsBuilder& Set(const TTtlSettings& settings);
    //! Supplies the replacement TTL configuration.
    TAlterTtlSettingsBuilder& Set(const std::string& columnName, const TDuration& expireAfter = TDuration::Zero());
    //! Supplies the replacement TTL configuration.
    TAlterTtlSettingsBuilder& Set(const std::string& columnName, EUnit columnUnit, const TDuration& expireAfter = TDuration::Zero());

    //! Adds the TTL change to the parent request settings.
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

//! Builds table attribute changes in an AlterTable request.
class TAlterAttributesBuilder {
public:
    TAlterAttributesBuilder(TAlterTableSettings& parent)
        : Parent_(parent)
    { }

    //! Adds or replaces a table attribute in the request. An empty value requests removal.
    TAlterAttributesBuilder& Alter(const std::string& key, const std::string& value) {
        AlterAttributes_[key] = value;
        return *this;
    }

    //! Adds a table attribute or replaces its value if present. An empty value requests removal.
    TAlterAttributesBuilder& Add(const std::string& key, const std::string& value) {
        return Alter(key, value);
    }

    //! Requests removal of a table attribute.
    TAlterAttributesBuilder& Drop(const std::string& key) {
        return Alter(key, "");
    }

    //! Replaces the pending attribute changes in the parent request. Put all changes in one builder.
    TAlterTableSettings& EndAlterAttributes();

private:
    TAlterTableSettings& Parent_;
    std::unordered_map<std::string, std::string> AlterAttributes_;
};

//! Builds changes to automatic partitioning in an AlterTable request.
class TAlterPartitioningSettingsBuilder {
public:
    explicit TAlterPartitioningSettingsBuilder(TAlterTableSettings& parent)
        : Parent_(parent)
    { }

    //! @copydoc TPartitioningSettingsBuilder::SetPartitioningBySize
    TAlterPartitioningSettingsBuilder& SetPartitioningBySize(bool enabled) {
        Builder_.SetPartitioningBySize(enabled);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetPartitioningByLoad
    TAlterPartitioningSettingsBuilder& SetPartitioningByLoad(bool enabled) {
        Builder_.SetPartitioningByLoad(enabled);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetPartitionSizeMb
    TAlterPartitioningSettingsBuilder& SetPartitionSizeMb(uint64_t sizeMb) {
        Builder_.SetPartitionSizeMb(sizeMb);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetMinPartitionsCount
    TAlterPartitioningSettingsBuilder& SetMinPartitionsCount(uint64_t count) {
        Builder_.SetMinPartitionsCount(count);
        return *this;
    }

    //! @copydoc TPartitioningSettingsBuilder::SetMaxPartitionsCount
    TAlterPartitioningSettingsBuilder& SetMaxPartitionsCount(uint64_t count) {
        Builder_.SetMaxPartitionsCount(count);
        return *this;
    }

    //! Adds the partitioning changes to the parent request settings.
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

    //! @fn TSelf& AppendAddColumns(const TTableColumn& value)
    //! Appends a column definition to add to the table. The request sends only its name, type, and column family.
    FLUENT_SETTING_VECTOR(TTableColumn, AddColumns);

    //! @fn TSelf& AppendDropColumns(const std::string& value)
    //! Appends the name of a column to drop from the table.
    FLUENT_SETTING_VECTOR(std::string, DropColumns);

    //! @fn TSelf& AppendAlterColumns(const TAlterTableColumn& value)
    //! Appends a change to an existing column.
    FLUENT_SETTING_VECTOR(TAlterTableColumn, AlterColumns);

    //! @fn TSelf& AppendAddIndexes(const TIndexDescription& value)
    //! Appends an index definition to build.
    FLUENT_SETTING_VECTOR(TIndexDescription, AddIndexes);
    //! @fn TSelf& AppendDropIndexes(const std::string& value)
    //! Appends the name of an index to drop.
    FLUENT_SETTING_VECTOR(std::string, DropIndexes);
    //! @fn TSelf& AppendRenameIndexes(const TRenameIndex& value)
    //! Appends an index rename, with optional replacement of the destination index.
    FLUENT_SETTING_VECTOR(TRenameIndex, RenameIndexes);

    //! @fn TSelf& AppendAddChangefeeds(const TChangefeedDescription& value)
    //! Appends a changefeed definition to create.
    FLUENT_SETTING_VECTOR(TChangefeedDescription, AddChangefeeds);
    //! @fn TSelf& AppendDropChangefeeds(const std::string& value)
    //! Appends the name of a changefeed to drop.
    FLUENT_SETTING_VECTOR(std::string, DropChangefeeds);

    //! Moves a column to the named column family.
    TSelf& AlterColumnFamily(std::string name, std::string family) {
        AlterColumns_.emplace_back(std::move(name), std::move(family));
        return *this;
    }

    //! @fn TSelf& AlterStorageSettings(const std::optional<TStorageSettings>& value)
    //! Changes the table's storage settings.
    FLUENT_SETTING_OPTIONAL(TStorageSettings, AlterStorageSettings);

    //! @fn TSelf& AppendAddColumnFamilies(const TColumnFamilyDescription& value)
    //! Appends a column family definition to add.
    FLUENT_SETTING_VECTOR(TColumnFamilyDescription, AddColumnFamilies);
    //! @fn TSelf& AppendAlterColumnFamilies(const TColumnFamilyDescription& value)
    //! Appends changes to an existing column family.
    FLUENT_SETTING_VECTOR(TColumnFamilyDescription, AlterColumnFamilies);

    // Kept as separate methods for MSVC.
    //! Sets or drops TTL according to the supplied change. An empty value leaves TTL unchanged.
    TSelf& AlterTtlSettings(const std::optional<TAlterTtlSettings>& value);
    //! Returns the requested TTL change, if any.
    const std::optional<TAlterTtlSettings>& GetAlterTtlSettings() const;

    //! @fn TSelf& AlterAttributes(const TAlterAttributes& value)
    //! Sets attributes to update. An empty value for an attribute removes it.
    FLUENT_SETTING(TAlterAttributes, AlterAttributes);

    //! @fn TSelf& SetCompactionPolicy(const std::string& value)
    //! Selects a named compaction policy for the table.
    FLUENT_SETTING(std::string, SetCompactionPolicy);

    //! @fn TSelf& AlterPartitioningSettings(const std::optional<TPartitioningSettings>& value)
    //! Changes the table's partitioning settings.
    FLUENT_SETTING_OPTIONAL(TPartitioningSettings, AlterPartitioningSettings);

    //! @fn TSelf& SetKeyBloomFilter(const std::optional<bool>& value)
    //! Enables or disables the primary-key Bloom filter.
    FLUENT_SETTING_OPTIONAL(bool, SetKeyBloomFilter);

    //! @fn TSelf& Compact(const std::optional<TCompact>& value)
    //! Requests compaction for the table.
    FLUENT_SETTING_OPTIONAL(TCompact, Compact);

    //! @fn TSelf& SetReadReplicasSettings(const std::optional<TReadReplicasSettings>& value)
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

    //! Starts configuring changes to table attributes.
    TAlterAttributesBuilder BeginAlterAttributes() {
        return TAlterAttributesBuilder(*this);
    }

    //! Starts configuring changes to automatic partitioning.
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
    //! @fn TSelf& WithKeyShardBoundary(const bool& value)
    //! Includes the primary-key boundaries between partitions.
    FLUENT_SETTING_DEFAULT(bool, WithKeyShardBoundary, false);

    //! @fn TSelf& WithTableStatistics(const bool& value)
    //! Includes table-level statistics, such as estimated row count and storage size.
    FLUENT_SETTING_DEFAULT(bool, WithTableStatistics, false);

    //! @fn TSelf& WithPartitionStatistics(const bool& value)
    //! Includes per-partition statistics. Requires WithTableStatistics.
    FLUENT_SETTING_DEFAULT(bool, WithPartitionStatistics, false);

    //! @fn TSelf& WithSetVal(const bool& value)
    //! Includes current sequence state in column definitions.
    FLUENT_SETTING_DEFAULT(bool, WithSetVal, false);

    //! @fn TSelf& WithShardNodesInfo(const bool& value)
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
    //! @fn TSelf& WithCollectFullDiagnostics(const bool& value)
    //! Includes full compilation diagnostics in the explain result.
    FLUENT_SETTING_DEFAULT(bool, WithCollectFullDiagnostics, false);
};

//! Request settings for preparing a query in a Table Service session.
struct TPrepareDataQuerySettings : public TOperationRequestSettings<TPrepareDataQuerySettings> {};

//! Settings for executing a data query through Table Service.
struct TExecDataQuerySettings : public TOperationRequestSettings<TExecDataQuerySettings> {
    //! @fn TSelf& KeepInQueryCache(const std::optional<bool>& value)
    //! Controls whether the server retains the query in its cache.
    FLUENT_SETTING_OPTIONAL(bool, KeepInQueryCache);

    //! @fn TSelf& CollectQueryStats(const std::optional<ECollectQueryStatsMode>& value)
    //! Selects which execution statistics to collect.
    FLUENT_SETTING_OPTIONAL(ECollectQueryStatsMode, CollectQueryStats);
};

//! Request settings for executing a schema query through Table Service.
struct TExecSchemeQuerySettings : public TOperationRequestSettings<TExecSchemeQuerySettings> {};

//! Request settings for starting an interactive transaction.
struct TBeginTxSettings : public TOperationRequestSettings<TBeginTxSettings> {};

//! Request settings for committing an interactive transaction.
struct TCommitTxSettings : public TOperationRequestSettings<TCommitTxSettings> {
    //! @fn TSelf& CollectQueryStats(const std::optional<ECollectQueryStatsMode>& value)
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

    //! @fn TSelf& From(const std::optional<TKeyBound>& value)
    //! Sets the lower primary-key bound, including whether the bound itself is included.
    FLUENT_SETTING_OPTIONAL(TKeyBound, From);

    //! @fn TSelf& To(const std::optional<TKeyBound>& value)
    //! Sets the upper primary-key bound, including whether the bound itself is included.
    FLUENT_SETTING_OPTIONAL(TKeyBound, To);

    //! @fn TSelf& AppendColumns(const std::string& value)
    //! Appends a column to return. An empty list selects all columns.
    FLUENT_SETTING_VECTOR(std::string, Columns);

    //! @fn TSelf& Ordered(bool value)
    //! Requests rows in primary-key order.
    FLUENT_SETTING_FLAG(Ordered);

    //! @fn TSelf& RowLimit(const std::optional<uint64_t>& value)
    //! Limits the total number of rows returned by the stream.
    FLUENT_SETTING_OPTIONAL(uint64_t, RowLimit);

    //! @fn TSelf& UseSnapshot(const std::optional<bool>& value)
    //! ReadTable always uses a server-side snapshot. Passing false returns BAD_REQUEST.
    FLUENT_SETTING_OPTIONAL(bool, UseSnapshot);

    //! @fn TSelf& BatchLimitBytes(const std::optional<uint64_t>& value)
    //! Gives the server a best-effort batch size limit in bytes.
    FLUENT_SETTING_OPTIONAL(uint64_t, BatchLimitBytes);

    //! @fn TSelf& BatchLimitRows(const std::optional<uint64_t>& value)
    //! Gives the server a best-effort limit on rows per batch.
    FLUENT_SETTING_OPTIONAL(uint64_t, BatchLimitRows);

    //! @fn TSelf& ReturnNotNullAsOptional(const std::optional<bool>& value)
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

    //! Returns new table builder
    TTableBuilder GetTableBuilder();

    //! Returns new params builder
    TParamsBuilder GetParamsBuilder();

    //! Returns new type builder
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

    //! Runs precommit callbacks and asynchronously commits the transaction if they succeed.
    TAsyncCommitTransactionResult Commit(const TCommitTxSettings& settings = TCommitTxSettings());

    //! Asynchronously rolls back the transaction and runs failure callbacks.
    TAsyncStatus Rollback(const TRollbackTxSettings& settings = TRollbackTxSettings());

    //! Returns the session that owns this transaction.
    TSession GetSession() const;

    //! Registers a callback to run before commit.
    void AddPrecommitCallback(TPrecommitTransactionCallback cb) override;

    //! Registers a callback to run after a failed commit RPC or after rollback.
    //! If a precommit callback fails, Commit() returns that status directly. Handle cleanup on that path.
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

    //! @fn TSelf& CommitTx(bool value)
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
    //! Reports whether the query came from the SDK's per-session cache. Requires a successful status.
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
    //! Reports whether the query came from the SDK's per-session cache.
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

//! Virtual timestamp of a snapshot used to read table rows.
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
//! One response from a streaming read. Check the status before accessing its payload.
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

    //! Returns the virtual timestamp of the snapshot, when the server reports one.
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
    //! Reads the next batch from a successfully opened table stream.
    //! Stop on EOS() or a failed part. Read again only after a successful part.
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

//! One scan-query response. A part may carry rows, statistics, or the end-of-stream status.
class TScanQueryPart : public TStreamPartStatus {
public:
    //! Returns whether this part carries result rows.
    bool HasResultSet() const { return ResultSet_.has_value(); }
    //! Returns the result rows. Requires HasResultSet().
    const TResultSet& GetResultSet() const { return *ResultSet_; }
    //! Moves the result rows out of this part. Requires HasResultSet().
    TResultSet ExtractResultSet() { return std::move(*ResultSet_); }

    //! Returns whether this part carries query statistics.
    bool HasQueryStats() const { return QueryStats_.has_value(); }
    //! Returns the query statistics. Requires HasQueryStats().
    const TQueryStats& GetQueryStats() const { return *QueryStats_; }
    //! Moves the query statistics out of this part. Requires HasQueryStats().
    TQueryStats ExtractQueryStats() { return std::move(*QueryStats_); }

    //! Returns whether the legacy diagnostics field is present. The string may be empty.
    //! @deprecated For query metadata, check HasQueryStats() and then inspect TQueryStats::GetMeta().
    bool HasDiagnostics() const { return Diagnostics_.has_value(); }
    //! Returns the legacy diagnostics string. Requires HasDiagnostics().
    //! @deprecated For query metadata, use GetQueryStats().GetMeta() after checking HasQueryStats().
    const std::string& GetDiagnostics() const { return *Diagnostics_; }
    //! Moves the legacy diagnostics string out of this part. Requires HasDiagnostics().
    //! @deprecated For query metadata, use GetQueryStats().GetMeta() after checking HasQueryStats().
    std::string&& ExtractDiagnostics() { return std::move(*Diagnostics_); }

    //! Returns whether the server supplied a snapshot timestamp in this part.
    bool HasVirtualTimestamp() const { return Vt_.has_value(); }
    //! Returns the snapshot timestamp. Requires HasVirtualTimestamp().
    const TVirtualTimestamp& GetVirtualTimestamp() const { return *Vt_; }
    //! Moves the snapshot timestamp out of this part. Requires HasVirtualTimestamp().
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
    //! Reads the next part from a successfully opened scan stream.
    //! Stop on EOS() or a failed part. Read again only after a successful part.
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

//! Holds external data source metadata returned by Table Service.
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

    //! Returns the external data source description on success.
    TExternalDataSourceDescription GetExternalDataSourceDescription() const;

private:
    TExternalDataSourceDescription ExternalDataSourceDescription_;
};

//! Holds external table metadata returned by Table Service.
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

    //! Returns the external table description on success.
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

    //! Returns the system view description on success.
    TSystemViewDescription GetSystemViewDescription() const;

private:
    TSystemViewDescription SystemViewDescription_;
};

} // namespace NTable
} // namespace NYdb
