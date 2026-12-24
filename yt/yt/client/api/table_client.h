#pragma once

#include "client_common.h"
#include "dynamic_table_client.h"

#include <yt/yt/client/table_client/chunk_stripe_statistics.h>
#include <yt/yt/client/table_client/columnar_statistics.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/constrained_schema.h>

#include <yt/yt/client/tablet_client/index_info.h>

#include <yt/yt/client/chaos_client/replication_card.h>

namespace NYT::NApi {

////////////////////////////////////////////////////////////////////////////////

struct TDetailedProfilingInfo final
{
    bool EnableDetailedTableProfiling = false;
    NYPath::TYPath TablePath;
    TDuration MountCacheWaitTime;
    TDuration PermissionCacheWaitTime;

    int WastedSubrequestCount = 0;

    std::vector<TErrorCode> RetryReasons;
};

DEFINE_REFCOUNTED_TYPE(TDetailedProfilingInfo)

struct TTableReaderOptions
    : public TTransactionalOptions
    , public TSuppressableAccessTrackingOptions
{
    bool Unordered = false;
    bool OmitInaccessibleColumns = false;
    bool OmitInaccessibleRows = false;
    bool EnableTableIndex = false;
    bool EnableRowIndex = false;
    bool EnableRangeIndex = false;
    bool EnableTabletIndex = false;
    bool EnableAnyUnpacking = true;
    NTableClient::TTableReaderConfigPtr Config;
};

struct TTableWriterOptions
    : public TTransactionalOptions
{
    bool ValidateAnyIsValidYson = false;

    NTableClient::TTableWriterConfigPtr Config;
};

struct TTabletRangeOptions
{
    std::optional<int> FirstTabletIndex;
    std::optional<int> LastTabletIndex;
};

struct TMountTableOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTabletRangeOptions
{
    NTabletClient::TTabletCellId CellId = NTabletClient::NullTabletCellId;
    std::vector<NTabletClient::TTabletCellId> TargetCellIds;
    bool Freeze = false;
};

struct TUnmountTableOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTabletRangeOptions
{
    bool Force = false;
};

struct TRemountTableOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTabletRangeOptions
{ };

struct TFreezeTableOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTabletRangeOptions
{ };

struct TUnfreezeTableOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTabletRangeOptions
{ };

struct TCancelTabletTransitionOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{ };

struct TReshardTableOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTabletRangeOptions
{
    std::optional<bool> Uniform;
    std::optional<bool> EnableSlicing;
    std::optional<double> SlicingAccuracy;
    std::vector<i64> TrimmedRowCounts;
    std::vector<i64> CumulativeDataWeights;
};

struct TReshardTableAutomaticOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTabletRangeOptions
{
    bool KeepActions = false;
};

struct TAlterTableOptions
    : public TTimeoutOptions
    , public TMutatingOptions
    , public TTransactionalOptions
{
    std::optional<NTableClient::TTableSchema> Schema;
    std::optional<NTableClient::TMasterTableSchemaId> SchemaId;
    std::optional<NTableClient::TConstrainedTableSchema> ConstrainedSchema;
    std::optional<NTableClient::TColumnNameToConstraintMap> Constraints;
    std::optional<bool> Dynamic;
    std::optional<NTabletClient::TTableReplicaId> UpstreamReplicaId;
    std::optional<NTableClient::ETableSchemaModification> SchemaModification;
    std::optional<NChaosClient::TReplicationProgress> ReplicationProgress;
    std::optional<NTransactionClient::TTimestamp> ClipTimestamp;

    //! Validates that no options unsupported by two-phase alter are present.
    //! Keep this method in sync when adding new options above.
    void ValidateForTwoPhaseAlter() const;
};

struct TTrimTableOptions
    : public TTimeoutOptions
{ };

struct TAlterTableReplicaOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{
    std::optional<bool> Enabled;
    std::optional<NTabletClient::ETableReplicaMode> Mode;
    std::optional<bool> PreserveTimestamps;
    std::optional<NTransactionClient::EAtomicity> Atomicity;
    std::optional<bool> EnableReplicatedTableTracker;
    std::optional<NYPath::TYPath> ReplicaPath;
    bool Force = false;
};

struct TGetTablePivotKeysOptions
    : public TTimeoutOptions
{
    bool RepresentKeyAsList = false;
};

struct TGetInSyncReplicasOptions
    : public TTimeoutOptions
    , public TSyncReplicaCacheOptions
{
    NTransactionClient::TTimestamp Timestamp = NTransactionClient::NullTimestamp;
};

struct TGetTabletInfosOptions
    : public TTimeoutOptions
{
    bool RequestErrors = false;
};

struct TTabletInfo
{
    struct TTableReplicaInfo
    {
        NTabletClient::TTableReplicaId ReplicaId;
        NTransactionClient::TTimestamp LastReplicationTimestamp;
        NTabletClient::ETableReplicaMode Mode;
        i64 CurrentReplicationRowIndex;
        i64 CommittedReplicationRowIndex;
        TError ReplicationError;
    };

    //! Currently only provided for ordered tablets.
    //! Indicates the total number of rows added to the tablet (including trimmed ones).
    // TODO(babenko): implement for sorted tablets
    i64 TotalRowCount = 0;

    //! Only makes sense for ordered tablet.
    //! Contains the number of front rows that are trimmed and are not guaranteed to be accessible.
    i64 TrimmedRowCount = 0;

    //! Only provided for ordered tablets.
    //! Contains the number of front rows (including trimmed ones) that are flushed to chunks.
    //! Never exceeds @flushed_row_count of the tablet at master.
    std::optional<i64> FlushedRowCount;

    //! Only makes sense for replicated tablets.
    //! Contains the number of rows that are yet to be committed.
    i64 DelayedLocklessRowCount = 0;

    //! Mostly makes sense for ordered tablets.
    //! Contains the barrier timestamp of the tablet cell containing the tablet, which lags behind the current timestamp.
    //! It is guaranteed that all transactions with commit timestamp not exceeding the barrier
    //! are fully committed; e.g. all their added rows are visible (and are included in TTabletInfo::TotalRowCount).
    NTransactionClient::TTimestamp BarrierTimestamp;

    //! Contains maximum timestamp of committed transactions.
    NTransactionClient::TTimestamp LastWriteTimestamp;

    //! Only makes sense for replicated tablets.
    std::optional<std::vector<TTableReplicaInfo>> TableReplicaInfos;

    //! Set if `RequestErrors` is present in command parameters.
    std::vector<TError> TabletErrors;
};

struct TGetTabletErrorsOptions
    : public TTimeoutOptions
{
    std::optional<i64> Limit;
};

struct TGetTabletErrorsResult
{
    bool Incomplete = false;
    THashMap<NTabletClient::TTabletId, std::vector<TError>> TabletErrors;
    THashMap<NTabletClient::TTableReplicaId, std::vector<TError>> ReplicationErrors;
};

struct TBalanceTabletCellsOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{
    bool KeepActions = false;
};

struct TTableBackupManifest
    : public NYTree::TYsonStruct
{
    NYTree::TYPath SourcePath;
    NYTree::TYPath DestinationPath;
    NTabletClient::EOrderedTableBackupMode OrderedMode;

    REGISTER_YSON_STRUCT(TTableBackupManifest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTableBackupManifest)

struct TBackupManifest
    : public NYTree::TYsonStruct
{
    THashMap<std::string, std::vector<TTableBackupManifestPtr>> Clusters;

    REGISTER_YSON_STRUCT(TBackupManifest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBackupManifest)

struct TCreateTableBackupOptions
    : public TTimeoutOptions
{
    TDuration CheckpointTimestampDelay = TDuration::Zero();
    TDuration CheckpointCheckPeriod = TDuration::Zero();
    TDuration CheckpointCheckTimeout = TDuration::Zero();

    bool Force = false;
    bool PreserveAccount = false;
};

struct TRestoreTableBackupOptions
    : public TTimeoutOptions
{
    bool Force = false;
    bool Mount = false;
    bool EnableReplicas = false;
    bool PreserveAccount = false;
};

struct TUpdateChaosTableReplicaProgressOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{
    NChaosClient::TReplicationProgress Progress;
    bool Force;
};

DECLARE_REFCOUNTED_STRUCT(TCreateSecondaryIndex);

struct TCreateSecondaryIndex
    : public NYTree::TYsonStruct
{
    NTabletClient::ESecondaryIndexKind Kind;
    NChaosClient::TReplicationCardId IndexReplicationCardId;
    NTabletClient::ETableToIndexCorrespondence Correspondence;
    std::optional<std::string> Predicate;
    std::optional<NTabletClient::TUnfoldedColumns> UnfoldedColumns;
    NTableClient::TTableSchemaPtr EvaluatedColumnsSchema;

    REGISTER_YSON_STRUCT(TCreateSecondaryIndex);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCreateSecondaryIndex)

DECLARE_REFCOUNTED_STRUCT(TProgressSecondaryIndexCorrespondence);

struct TProgressSecondaryIndexCorrespondence
    : public NYTree::TYsonStruct
{
    NChaosClient::TReplicationCardId IndexReplicationCardId;
    NTabletClient::ETableToIndexCorrespondence NewCorrespondence;

    REGISTER_YSON_STRUCT(TProgressSecondaryIndexCorrespondence);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TProgressSecondaryIndexCorrespondence)

struct TAlterReplicationCardOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{
    NTabletClient::TReplicatedTableOptionsPtr ReplicatedTableOptions;
    std::optional<bool> EnableReplicatedTableTracker;
    std::optional<NChaosClient::TReplicationCardCollocationId> ReplicationCardCollocationId;
    NTabletClient::TReplicationCollocationOptionsPtr CollocationOptions;
    TCreateSecondaryIndexPtr CreateSecondaryIndex;
    NChaosClient::TReplicationCardId DestroySecondaryIndex;
    TProgressSecondaryIndexCorrespondencePtr ProgressSecondaryIndexCorrespondence;
};

struct TGetReplicationCardOptions
    : public TTimeoutOptions
    , public NChaosClient::TReplicationCardFetchOptions
{
    bool BypassCache = false;
};

struct TGetColumnarStatisticsOptions
    : public TTransactionalOptions
    , public TTimeoutOptions
{
    NChunkClient::TFetchChunkSpecConfigPtr FetchChunkSpecConfig;
    NChunkClient::TFetcherConfigPtr FetcherConfig;
    NTableClient::EColumnarStatisticsFetcherMode FetcherMode = NTableClient::EColumnarStatisticsFetcherMode::FromNodes;
    bool EnableEarlyFinish = true;
    bool EnableReadSizeEstimation = false;
};

struct TPartitionTablesOptions
    : public TTransactionalOptions
    , public TTimeoutOptions
{
    NChunkClient::TFetchChunkSpecConfigPtr FetchChunkSpecConfig;
    NChunkClient::TFetcherConfigPtr FetcherConfig;
    NChunkClient::TChunkSliceFetcherConfigPtr ChunkSliceFetcherConfig;
    NTableClient::ETablePartitionMode PartitionMode = NTableClient::ETablePartitionMode::Unordered;
    std::optional<i64> DataWeightPerPartition;
    std::optional<i64> CompressedDataSizePerPartition;
    std::optional<int> MaxPartitionCount;
    bool AdjustDataWeightPerPartition = true;
    bool EnableKeyGuarantee = false;

    //! Whether to return cookies that can be fed to CreateTablePartitionReader.
    //! If #EnableCookies is true and both #DataWeightPerPartition and #CompressedDataSizePerPartition are std::nullopt,
    //! return one cookie per static table row range in input path and range order.
    //! An omitted range list selects the whole table.
    //! Nonempty ranges for each input path must together form a contiguous interval.
    bool EnableCookies = false;
    //! Whether to include node descriptors in the cookie (effective only when EnableCookies is true).
    //! Increases cookie size but likely reduces read latency with ReadTablePartition.
    bool FetchCookieNodeDescriptors = false;

    bool OmitInaccessibleRows = false;
};

struct TReadTablePartitionOptions
    : public TTableReaderOptions
{ };

YT_DEFINE_STRONG_TYPEDEF(TTablePartitionCookiePtr, NSignature::TSignaturePtr);

struct TMultiTablePartition
{
    //! Table ranges are indexed by table index.
    std::vector<NYPath::TRichYPath> TableRanges;

    //! Cookie that can be fed into CreateTablePartitionReader.
    TTablePartitionCookiePtr Cookie;

    //! Aggregate statistics of all the table ranges in the partition.
    NTableClient::TChunkStripeStatistics AggregateStatistics;
};

void Serialize(const TMultiTablePartition& partitions, NYson::IYsonConsumer* consumer);

struct TMultiTablePartitions
{
    std::vector<TMultiTablePartition> Partitions;
};

void Serialize(const TMultiTablePartitions& partitions, NYson::IYsonConsumer* consumer);

struct TLocateSkynetShareOptions
    : public TTimeoutOptions
{
    NChunkClient::TFetchChunkSpecConfigPtr Config;
};

////////////////////////////////////////////////////////////////////////////////

struct ITableClientBase
    : public IDynamicTableClientBase
{
    virtual TFuture<ITableReaderPtr> CreateTableReader(
        const NYPath::TRichYPath& path,
        const TTableReaderOptions& options = {}) = 0;

    virtual TFuture<ITableWriterPtr> CreateTableWriter(
        const NYPath::TRichYPath& path,
        const TTableWriterOptions& options = {}) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct ITableClient
{
    virtual ~ITableClient() = default;

    virtual TFuture<void> MountTable(
        const NYPath::TYPath& path,
        const TMountTableOptions& options = {}) = 0;

    virtual TFuture<void> UnmountTable(
        const NYPath::TYPath& path,
        const TUnmountTableOptions& options = {}) = 0;

    virtual TFuture<void> RemountTable(
        const NYPath::TYPath& path,
        const TRemountTableOptions& options = {}) = 0;

    virtual TFuture<void> FreezeTable(
        const NYPath::TYPath& path,
        const TFreezeTableOptions& options = {}) = 0;

    virtual TFuture<void> UnfreezeTable(
        const NYPath::TYPath& path,
        const TUnfreezeTableOptions& options = {}) = 0;

    virtual TFuture<void> CancelTabletTransition(
        NTabletClient::TTabletId tabletId,
        const TCancelTabletTransitionOptions& options = {}) = 0;

    virtual TFuture<void> ReshardTable(
        const NYPath::TYPath& path,
        const std::vector<NTableClient::TLegacyOwningKey>& pivotKeys,
        const TReshardTableOptions& options = {}) = 0;

    virtual TFuture<void> ReshardTable(
        const NYPath::TYPath& path,
        int tabletCount,
        const TReshardTableOptions& options = {}) = 0;

    virtual TFuture<std::vector<NTabletClient::TTabletActionId>> ReshardTableAutomatic(
        const NYPath::TYPath& path,
        const TReshardTableAutomaticOptions& options = {}) = 0;

    virtual TFuture<void> TrimTable(
        const NYPath::TYPath& path,
        int tabletIndex,
        i64 trimmedRowCount,
        const TTrimTableOptions& options = {}) = 0;

    virtual TFuture<void> AlterTable(
        const NYPath::TYPath& path,
        const TAlterTableOptions& options = {}) = 0;

    virtual TFuture<void> AlterTableReplica(
        NTabletClient::TTableReplicaId replicaId,
        const TAlterTableReplicaOptions& options = {}) = 0;

    virtual TFuture<NYson::TYsonString> GetTablePivotKeys(
        const NYPath::TYPath& path,
        const TGetTablePivotKeysOptions& options = {}) = 0;

    virtual TFuture<void> CreateTableBackup(
        const TBackupManifestPtr& manifest,
        const TCreateTableBackupOptions& options = {}) = 0;

    virtual TFuture<void> RestoreTableBackup(
        const TBackupManifestPtr& manifest,
        const TRestoreTableBackupOptions& options = {}) = 0;

    virtual TFuture<std::vector<NTabletClient::TTableReplicaId>> GetInSyncReplicas(
        const NYPath::TYPath& path,
        const NTableClient::TNameTablePtr& nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TGetInSyncReplicasOptions& options = {}) = 0;

    //! Same as above but returns the list of replicas that are in sync w.r.t. all of the table keys.
    virtual TFuture<std::vector<NTabletClient::TTableReplicaId>> GetInSyncReplicas(
        const NYPath::TYPath& path,
        const TGetInSyncReplicasOptions& options = {}) = 0;

    virtual TFuture<std::vector<TTabletInfo>> GetTabletInfos(
        const NYPath::TYPath& path,
        const std::vector<int>& tabletIndexes,
        const TGetTabletInfosOptions& options = {}) = 0;

    virtual TFuture<TGetTabletErrorsResult> GetTabletErrors(
        const NYPath::TYPath& path,
        const TGetTabletErrorsOptions& options = {}) = 0;

    virtual TFuture<std::vector<NTabletClient::TTabletActionId>> BalanceTabletCells(
        const std::string& tabletCellBundle,
        const std::vector<NYPath::TYPath>& movableTables,
        const TBalanceTabletCellsOptions& options = {}) = 0;

    virtual TFuture<NChaosClient::TReplicationCardPtr> GetReplicationCard(
        const NChaosClient::TReplicationCardId replicationCardId,
        const TGetReplicationCardOptions& options = {}) = 0;

    virtual TFuture<void> UpdateChaosTableReplicaProgress(
        NChaosClient::TReplicaId replicaId,
        const TUpdateChaosTableReplicaProgressOptions& options = {}) = 0;

    virtual TFuture<void> AlterReplicationCard(
        NChaosClient::TReplicationCardId replicationCardId,
        const TAlterReplicationCardOptions& options = {}) = 0;

    virtual TFuture<TSkynetSharePartsLocationsPtr> LocateSkynetShare(
        const NYPath::TRichYPath& path,
        const TLocateSkynetShareOptions& options = {}) = 0;

    virtual TFuture<std::vector<NTableClient::TColumnarStatistics>> GetColumnarStatistics(
        const std::vector<NYPath::TRichYPath>& path,
        const TGetColumnarStatisticsOptions& options = {}) = 0;

    virtual TFuture<TMultiTablePartitions> PartitionTables(
        const std::vector<NYPath::TRichYPath>& paths,
        const TPartitionTablesOptions& options = {}) = 0;

    /**
     * Read table partition that was previously received from PartitionTables method.
     * This method is cheaper than ReadTable since such reading doesn't make request to master in typical case.
     */
    virtual TFuture<ITablePartitionReaderPtr> CreateTablePartitionReader(
        const TTablePartitionCookiePtr& cookie,
        const TReadTablePartitionOptions& options = {}) = 0;

    /// Creates table reader with format serialization.
    virtual TFuture<IFormattedTableReaderPtr> CreateFormattedTableReader(
        const NYPath::TRichYPath& path,
        const NYson::TYsonString& format,
        const TTableReaderOptions& options = {}) = 0;

    /// Creates partition table reader with format serialization.
    virtual TFuture<IFormattedTableReaderPtr> CreateFormattedTablePartitionReader(
        const TTablePartitionCookiePtr& cookie,
        const NYson::TYsonString& format,
        const TReadTablePartitionOptions& options = {}) = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi
