#pragma once

#include "dedicated_pipe_pool.h"
#include "schemeshard_table_description.h"

#include <ydb/core/persqueue/public/constants.h>
#include "olap/manager/manager.h"
#include "operation_queue_timer.h"
#include "schemeshard.h"
#include "schemeshard__operation.h"
#include "schemeshard__stats.h"
#include "schemeshard_backup.h"
#include "schemeshard_set_column_constraint.h"
#include "schemeshard_domain_links.h"
#include "schemeshard_export.h"
#include "schemeshard_forced_compaction.h"
#include "schemeshard_import.h"
#include "schemeshard_info_types.h"
#include "schemeshard_db_ref_map.h"
#include "schemeshard_path.h"
#include "schemeshard_path_element.h"
#include "schemeshard_private.h"
#include "schemeshard_schema.h"
#include "schemeshard_self_pinger.h"
#include "schemeshard_shard_deleter.h"
#include "schemeshard_tx_infly.h"
#include "schemeshard_types.h"
#include "schemeshard__root_shred_manager.h"
#include "schemeshard__tenant_shred_manager.h"

#include <ydb/core/base/channel_profiles.h>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/storage_pools.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/base/tx_processing.h>
#include <ydb/core/blob_depot/events.h>
#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/blobstorage/base/blobstorage_shred_events.h>
#include <ydb/core/blockstore/core/blockstore.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/external_sources/external_source_factory.h>
#include <ydb/core/filestore/core/filestore.h>
#include <ydb/core/kesus/tablet/events.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/protos/auth.pb.h>
#include <ydb/core/protos/blockstore_config.pb.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/protos/filestore_config.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/tablet/pipe_tracker.h>
#include <ydb/core/tablet/tablet_counters.h>
#include <ydb/core/tablet/tablet_pipe_client_cache.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tablet_flat/flat_dbase_scheme.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/columnshard/bg_tasks/events/local.h>
#include <ydb/core/tx/columnshard/bg_tasks/manager/manager.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/message_seqno.h>
#include <ydb/core/tx/replication/controller/public_events.h>
#include <ydb/core/tx/scheme_board/events_schemeshard.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/sequenceshard/public/events.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/util/pb.h>
#include <ydb/core/util/token_bucket.h>
#include <ydb/core/ydb_convert/table_profiles.h>

#include <ydb/library/login/login.h>

#include <util/generic/list.h>
#include <util/generic/ptr.h>

#include <library/cpp/containers/absl/flat_hash_map.h>

namespace NKikimr::NSchemeShard::NBackground {
struct TEvListRequest;
}

namespace NKikimr::TEvKeyValue {
    struct TEvVacuumResponse;
    using TEvVacuumResponse__HandlePtr = TAutoPtr<NActors::TEventHandle<TEvVacuumResponse>>;
}

namespace NKikimr::NTestShard {
    struct TEvControlResponse;
    using TEvControlResponse__HandlePtr = TAutoPtr<NActors::TEventHandle<TEvControlResponse>>;
}

namespace NKikimr {
namespace NSchemeShard {

extern const ui64 NEW_TABLE_ALTER_VERSION;
extern ui64 gVectorIndexSeed; // for tests only

// Forward declaration for incremental restore context
struct TIncrementalRestoreState;

// Forward declaration for index build info
struct TIndexBuildInfo;
struct TSetColumnConstraintOperationInfo;
struct TIndexBuildShardStatus;

// Dst-specific description enrichment for posting tables of KMeans/HNSW
// indexes: clears the build-transient fields and derives `LocalHnswIndex`
// from the owning (destination) index. No-op for other tables.
void FillHnswPostingTableDescription(
    const TSchemeShard& ss, TPathId tableId, bool pendingIndex,
    NKikimrSchemeOp::TTableDescription* tableDescr
);

// Number of overridable split/merge knobs (indexes into the provenance array
// returned by ResolveSplitMergeSettingsSources).
static constexpr size_t SplitMergeSettingsOverridableCount = 5;

// Knob order of the overridable split/merge settings.
enum class ESplitMergeSetting : size_t {
    SplitByLoadEnabled = 0,
    MergeBySizeEnabled = 1,
    MergeByLoadMinUptimeSec = 2,
    MergeByLoadMinLowLoadDurationSec = 3,
    MaxShardsToMerge = 4,
};

// Source of a resolved setting value: the layer it came from. The line
// comments are the generated serialization strings.
enum class ESplitMergeSettingSource : ui8 {
    ICB = 0,                // ICB
    DATABASE = 1,           // DATABASE
    CONFIG_DATABASE = 2,    // CONFIG_DATABASE
    CONFIG = 3,             // CONFIG
    CODE = 4,               // CODE
};

class TSchemeShard
    : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TSchemeShard>>
    , public NTabletFlatExecutor::TTabletExecutedFlat
    , public IQuotaCounters
{
private:
    class TPipeClientFactory : public NTabletPipe::IClientFactory {
    public:
        TPipeClientFactory(TSchemeShard* self)
            : Self(self)
        { }

        TActorId CreateClient(const TActorContext& ctx, ui64 tabletId, const NTabletPipe::TClientConfig& pipeConfig) override;

    private:
        TSchemeShard* Self;
    };

    using TBackgroundCompactionQueue = NOperationQueue::TOperationQueueWithTimer<
        TShardCompactionInfo,
        TCompactionQueueImpl,
        TEvPrivate::EvRunBackgroundCompaction,
        NKikimrServices::FLAT_TX_SCHEMESHARD,
        NKikimrServices::TActivity::SCHEMESHARD_BACKGROUND_COMPACTION>;

    class TBackgroundCompactionStarter : public TBackgroundCompactionQueue::IStarter {
    public:
        TBackgroundCompactionStarter(TSchemeShard* self)
            : Self(self)
        { }

        NOperationQueue::EStartStatus StartOperation(const TShardCompactionInfo& info) override {
            return Self->StartBackgroundCompaction(info);
        }

        void OnTimeout(const TShardCompactionInfo& info) override {
            Self->OnBackgroundCompactionTimeout(info);
        }

    private:
        TSchemeShard* Self;
    };

    using TBorrowedCompactionQueue = NOperationQueue::TOperationQueueWithTimer<
        TShardIdx,
        TFifoQueue<TShardIdx>,
        TEvPrivate::EvRunBorrowedCompaction,
        NKikimrServices::FLAT_TX_SCHEMESHARD,
        NKikimrServices::TActivity::SCHEMESHARD_BORROWED_COMPACTION>;

    class TBorrowedCompactionStarter : public TBorrowedCompactionQueue::IStarter {
    public:
        TBorrowedCompactionStarter(TSchemeShard* self)
            : Self(self)
        { }

        NOperationQueue::EStartStatus StartOperation(const TShardIdx& shardIdx) override {
            return Self->StartBorrowedCompaction(shardIdx);
        }

        void OnTimeout(const TShardIdx& shardIdx) override {
            Self->OnBorrowedCompactionTimeout(shardIdx);
        }

    private:
        TSchemeShard* Self;
    };

    using TForcedCompactionQueue = NOperationQueue::TOperationQueueWithTimer<
        TShardIdx,
        TFifoQueue<TShardIdx>,
        TEvPrivate::EvRunForcedCompaction,
        NKikimrServices::FLAT_TX_SCHEMESHARD,
        NKikimrServices::TActivity::SCHEMESHARD_FORCED_COMPACTION>;

    class TForcedCompactionStarter : public TForcedCompactionQueue::IStarter {
    public:
        TForcedCompactionStarter(TSchemeShard* self)
            : Self(self)
        { }

        NOperationQueue::EStartStatus StartOperation(const TShardIdx& shardIdx) override {
            return Self->StartForcedCompaction(shardIdx);
        }

        void OnTimeout(const TShardIdx& shardIdx) override {
            Self->OnForcedCompactionTimeout(shardIdx);
        }

    private:
        TSchemeShard* Self;
    };

    using TBackgroundCleaningQueue = NOperationQueue::TOperationQueueWithTimer<
        TPathId,
        TFifoQueue<TPathId>,
        TEvPrivate::EvRunBackgroundCleaning,
        NKikimrServices::FLAT_TX_SCHEMESHARD,
        NKikimrServices::TActivity::SCHEMESHARD_BACKGROUND_CLEANING>;

    class TBackgroundCleaningStarter : public TBackgroundCleaningQueue::IStarter {
    public:
        TBackgroundCleaningStarter(TSchemeShard* self)
            : Self(self)
        { }

        NOperationQueue::EStartStatus StartOperation(const TPathId& pathId) override {
            return Self->StartBackgroundCleaning(pathId);
        }

        void OnTimeout(const TPathId& pathId) override {
            Self->OnBackgroundCleaningTimeout(pathId);
        }

    private:
        TSchemeShard* Self;
    };

public:
    static constexpr ui32 DefaultPQTabletPartitionsCount = 1;
    static constexpr ui32 MaxPQTabletPartitionsCount = 1000;
    static constexpr ui64 MaxPQWriteSpeedPerPartition = NPQ::MAX_WRITE_SPEED_PER_PARTITION;
    static constexpr ui32 MaxPQLifetimeSeconds = 31 * 86400;
    static constexpr ui32 PublishChunkSize = 1000;

    static const TSchemeLimits DefaultLimits;

    TIntrusivePtr<TChannelProfiles> ChannelProfiles;

    TTableProfiles TableProfiles;
    bool TableProfilesLoaded = false;
    THashSet<std::pair<ui64, ui32>> TableProfilesWaiters;

    TControlWrapper AllowConditionalEraseOperations;
    TControlWrapper AllowServerlessStorageBilling;
    TControlWrapper DisablePublicationsOfDropping;
    TControlWrapper FillAllocatePQ;
    TControlWrapper TolerateOrphanedPaths;
    bool HasOrphanPlaceholders = false; // in-memory, set by TTxInit

    // Shared with NTabletFlatExecutor::TExecutor
    TControlWrapper MaxCommitRedoMB;

    TSplitMergeICBControls SplitSettingsICBControls;

    // Resolved split/merge settings (node-level controls + the main subdomain's
    // stored overrides); read via GetSplitMergeSettings, refreshed by
    // RecomputeSplitMergeSettings.
    TSplitMergeSettings SplitMergeSettings;

    // Per-knob provenance: the base (node level) and effective (after the
    // database override) value sources; indexes are ESplitMergeSetting.
    struct TSplitMergeProvenance {
        ESplitMergeSettingSource Base = ESplitMergeSettingSource::ICB;
        ESplitMergeSettingSource Effective = ESplitMergeSettingSource::ICB;
    };

    // Console-config sections, as last delivered to this node. In-memory
    // only; feeds the per-setting source labeling.
    NKikimrDatabaseSettings::TDatabaseSettings LastConfigView;

    TBackupSettings BackupSettings;

    TIncrementalRestoreSettings IncrementalRestoreSettings;

    struct TTenantInitState {
        enum EInitState {
            InvalidState = 0,
            Uninitialized = 1,
            Inprogress = 2,
            ReadOnlyPreview = 50,
            Done = 100,
        };
    };
    TTenantInitState::EInitState InitState = TTenantInitState::InvalidState;

    // In RO mode we don't accept any modifications from users but process all in-flight operations in normal way
    bool IsReadOnlyMode = false;
    // Set at the start of destruction so TPathDbRef::Release() during member
    // teardown does not touch already-destroyed members (PathsById,
    // CleanDroppedPathsCandidates, ...).
    bool IsBeingDestroyed = false;

    bool IsDomainSchemeShard = false;

    TPathId ParentDomainId = InvalidPathId;
    TString ParentDomainEffectiveACL;
    ui64 ParentDomainEffectiveACLVersion = 0;
    TEffectiveACL ParentDomainCachedEffectiveACL;
    TString ParentDomainOwner;

    THashSet<TString> SystemBackupSIDs;
    TInstant ServerlessStorageLastBillTime;

    TParentDomainLink ParentDomainLink;
    TSubDomainsLinks SubDomainsLinks;

    TVector<TString> RootPathElements;

    ui64 MaxIncompatibleChange = 0;
    THashMap<TPathId, TPathElement::TPtr> PathsById;
    TLocalPathId NextLocalPathId = 0;
    ui64 DatabaseSchemaVersion = 0;

    // Every TDbRefMap below registers here from its constructor (it takes
    // `this` and this list), so Clear() disarms+drops them all by iteration and
    // a map cannot be declared without being registered.
    TVector<IDbRefMap*> DbRefMaps;

    TDbRefMap<TTableInfo::TPtr> Tables{"Tables", this, DbRefMaps};
    THashMap<TPathId, TTableInfo::TPtr> TTLEnabledTables;

    // Batch processing for conditional erase responses
    TVector<TEvDataShard::TEvConditionalEraseRowsResponse::TPtr> PendingCondEraseResponses;
    TInstant PendingCondEraseResponsesStartTime;
    ui32 CondEraseResponseBatchSize = 100;
    TDuration CondEraseResponseBatchMaxTime = TDuration::MilliSeconds(100);
    ui32 MaxTTLShardsInFlight = 0;

    TDbRefMap<TTableIndexInfo::TPtr> Indexes{"Indexes", this, DbRefMaps};
    TDbRefMap<TCdcStreamInfo::TPtr> CdcStreams{"CdcStreams", this, DbRefMaps};
    TDbRefMap<TSequenceInfo::TPtr> Sequences{"Sequences", this, DbRefMaps};
    TDbRefMap<TReplicationInfo::TPtr> Replications{"Replications", this, DbRefMaps};
    TDbRefMap<TBlobDepotInfo::TPtr> BlobDepots{"BlobDepots", this, DbRefMaps};

    THashMap<TPathId, TSet<TTxId>> TablesWithSnapshots;
    THashMap<TTxId, TSet<TPathId>> SnapshotTables;
    THashMap<TTxId, TStepId> SnapshotsStepIds;

    THashMap<TPathId, TTxId> LockedPaths;

    TDbRefMap<TTopicInfo::TPtr> Topics{"Topics", this, DbRefMaps};
    TDbRefMap<TRtmrVolumeInfo::TPtr> RtmrVolumes{"RtmrVolumes", this, DbRefMaps};
    TDbRefMap<TSolomonVolumeInfo::TPtr> SolomonVolumes{"SolomonVolumes", this, DbRefMaps};
    TDbRefMap<TSubDomainInfo::TPtr> SubDomains{"SubDomains", this, DbRefMaps};
    TDbRefMap<TBlockStoreVolumeInfo::TPtr> BlockStoreVolumes{"BlockStoreVolumes", this, DbRefMaps};
    TDbRefMap<TFileStoreInfo::TPtr> FileStoreInfos{"FileStoreInfos", this, DbRefMaps};
    TDbRefMap<TKesusInfo::TPtr> KesusInfos{"KesusInfos", this, DbRefMaps};
    TDbRefMap<TOlapStoreInfo::TPtr> OlapStores{"OlapStores", this, DbRefMaps};
    TDbRefMap<TExternalTableInfo::TPtr> ExternalTables{"ExternalTables", this, DbRefMaps};
    TDbRefMap<TExternalDataSourceInfo::TPtr> ExternalDataSources{"ExternalDataSources", this, DbRefMaps};
    TDbRefMap<TViewInfo::TPtr> Views{"Views", this, DbRefMaps};
    TDbRefMap<TResourcePoolInfo::TPtr> ResourcePools{"ResourcePools", this, DbRefMaps};
    TDbRefMap<TBackupCollectionInfo::TPtr> BackupCollections{"BackupCollections", this, DbRefMaps};
    TDbRefMap<TSysViewInfo::TPtr> SysViews{"SysViews", this, DbRefMaps};
    TDbRefMap<TSecretInfo::TPtr> Secrets{"Secrets", this, DbRefMaps};
    TDbRefMap<TStreamingQueryInfo::TPtr> StreamingQueries{"StreamingQueries", this, DbRefMaps};
    THashSet<TPathId> TableInBackupCollections;
    TDbRefMap<TTestShardSetInfo::TPtr> TestShardSets{"TestShardSets", this, DbRefMaps};

    TTempDirsState TempDirsState;

    TTablesStorage ColumnTables;
    std::shared_ptr<NKikimr::NOlap::NBackground::TSessionsManager> BackgroundSessionsManager;

    // it is only because we need to manage undo of upgrade subdomain, finally remove it
    THashMap<TPathId, TVector<TTabletId>> RevertedMigrations;

    THashMap<TTxId, TOperation::TPtr> Operations;
    THashMap<TTxId, TPublicationInfo> Publications;
    THashMap<TOperationId, TTxState> TxInFlight;
    // One entry per database domain path; a SchemeShard may serve multiple databases.
    THashMap<TPathId, NKikimrScheme::TDatabaseFreezeState> DatabaseFreezeStates;
    THashMap<TPathId, TActorId> DatabaseFreezeWorkers;
    // Pending progress is rebuilt by the worker after a restart, unlike the
    // durable result in DatabaseFreezeStates.
    THashMap<TPathId, TString> DatabaseFreezeProgress;
    bool IsDatabaseFreezeBlocking(const NKikimrSchemeOp::TModifyScheme& transaction);
    bool IsDatabaseFreezeBlocking(const TPathId& pathId) const;
    bool HasDatabaseFreezeSchemaWork(const TPathId& domainId) const;
    void Handle(TEvSchemeShard::TEvDatabaseFreeze::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvDatabaseFreezeResult::TPtr& ev, const TActorContext& ctx);
    struct TTxDatabaseFreeze;
    struct TTxDatabaseFreezeDone;
    THashMap<TPathId, TPathDbRef> OwnDbRefs; // path's own type info record ref
    THashMap<TOperationId, NKikimrSchemeOp::TLongIncrementalRestoreOp> LongIncrementalRestoreOps;
    // Inventory of durable rows, independent of active restore bookkeeping.
    // Completed headers remain until FORGET/DROP; legacy items may have no state.
    // Rebuilt on init and maintained by the persistence helpers below, so DROP
    // can remove all owned records without reads in its plan callback.
    THashMap<ui64, TPathId> PersistedIncrementalRestoreOps;
    THashMap<ui64, THashSet<ui32>> PersistedIncrementalRestoreItems;

    // Simplified state tracking for sequential incremental restore


    THashMap<ui64, TIncrementalRestoreState> IncrementalRestoreStates;
    THashMap<TOperationId, ui64> IncrementalRestoreOperationToState;
    // Transient (not persisted): cleared on reboot so operations restart fresh.
    THashSet<TOperationId> FailedIncrementalRestoreOperations;

    ui64 NextLocalShardIdx = 0;
    THashMap<TShardIdx, TShardInfo> ShardInfos;
    THashMap<TShardIdx, THashMap<TPathId, TTxId>> SharedShards; // Maps shard to all paths that share it, with per-entry LastTxId
    THashMap<TShardIdx, TAdoptedShard> AdoptedShards;
    THashMap<TTabletId, TShardIdx> TabletIdToShardIdx;
    THashMap<TShardIdx, TVector<TActorId>> ShardDeletionSubscribers; // for tests

    // in case of integral hists we need to remember what values we have set
    struct TPartitionMetrics {
        ui64 SearchHeight = 0;
        ui64 RowDeletes = 0;
        ui32 HoursSinceFullCompaction = 0;
    };
    THashMap<TShardIdx, TPartitionMetrics> PartitionMetricsMap;

    TActorId SchemeBoardPopulator;

    static constexpr ui32 InitiateCachedTxIdsCount = 100;
    TDeque<TTxId> CachedTxIds;
    TActorId TxAllocatorClient;

    TAutoPtr<NTabletPipe::IClientCache> PipeClientCache;
    TPipeTracker PipeTracker;

    TBackgroundCompactionStarter BackgroundCompactionStarter;
    TBackgroundCompactionQueue* BackgroundCompactionQueue = nullptr;

    TBorrowedCompactionStarter BorrowedCompactionStarter;
    TBorrowedCompactionQueue* BorrowedCompactionQueue = nullptr;

    TForcedCompactionStarter ForcedCompactionStarter;
    TForcedCompactionQueue* ForcedCompactionQueue = nullptr;

    enum class ECompactionType : ui64 {
        Unspecified = 0,
        Background = 1,
        Forced = 2,
    };

    TBackgroundCleaningStarter BackgroundCleaningStarter;
    TBackgroundCleaningQueue* BackgroundCleaningQueue = nullptr;

    struct TBackgroundCleaningState {
        THashSet<TTxId> TxIds;
        TVector<NKikimr::TPathId> DirsToRemove;

        size_t ObjectsToDrop = 0;
        size_t ObjectsDropped = 0;

        bool NeedToRetryLater = false;
    };
    THashMap<TPathId, TBackgroundCleaningState> BackgroundCleaningState;
    THashMap<TTxId, TPathId> BackgroundCleaningTxToDirPathId;
    NKikimrConfig::TBackgroundCleaningConfig::TRetrySettings BackgroundCleaningRetrySettings;

    // shardIdx -> clientId
    THashMap<TShardIdx, TActorId> RunningBorrowedCompactions;

    THashSet<TShardIdx> ShardsWithBorrowed; // shards have parts from another shards
    THashSet<TShardIdx> ShardsWithLoaned;   // shards have parts loaned to another shards

    // Split/merge candidacy memory + cross-table fair scheduler (EnableSplitMergeDemandTracking /
    // EnableSplitMergeFairScheduling). All in-memory, lost on restart. Empty/zero when the flag is off.
    TList<TPathId> SplitMergeRevisitQueue;          // round-robin FIFO of tables with deferred candidates
    bool SplitMergeRevisitScheduled = false;        // at most one TEvRevisitSplitMerge in flight
    THashSet<TPathId> TablesWithDeferredSplitMerge; // tables with a non-empty deferred set (counter source)


    bool EnableBackgroundCompaction = false;
    bool EnableBackgroundCompactionServerless = false;
    bool EnableBorrowedSplitCompaction = false;
    bool EnableMoveIndex = true;
    bool EnableRebuildIndex = false;
    bool EnableAlterDatabaseCreateHiveFirst = false;
    bool EnableStatistics = false;
    bool EnableWasmCompileController = false;
    bool EnableServerlessExclusiveDynamicNodes = false;
    bool EnableAddColumsWithDefaults = false;
    bool EnableReplaceIfExistsForExternalEntities = false;
    bool EnableTempTables = false;
    bool EnableResourcePoolsOnServerless = false;
    bool EnableInitialUniqueIndex = false;
    bool EnableAddUniqueIndex = false;
    // Boot-only: baked in OnActivateExecutor, skipped by ApplyConsoleConfigs —
    // a config reload needs a restart.
    bool EnableOnlineAddUniqueIndex = false;
    bool EnableConsistentVectorIndexBuild = false;
    bool EnableHnswIndex = false;
    bool EnableFulltextIndex = false;
    bool EnableCompactFulltextIndex = false;
    bool EnableJsonIndex = false;
    bool EnableExternalDataSourcesOnServerless = false;
    bool EnableShred = false;
    bool EnableExternalSourceSchemaInference = false;
    bool EnableVectorIndexTtl = false;

    TShardDeleter ShardDeleter;

    // Counter-strike stuff
    TTabletCountersBase* TabletCounters = nullptr;
    TAutoPtr<TTabletCountersBase> TabletCountersPtr;

    TAutoPtr<TSelfPinger> SelfPinger;

    TActorId SysPartitionStatsCollector;

    TActorId TabletMigrator;

    ui32 MaxCdcInitialScanShardsInFlight = 10;
    ui32 MaxRestoreBuildIndexShardsInFlight = 0;
    ui32 MaxBuildIndexShardsInFlight = 0;
    ui32 MaxStoredIndexBuilds = 0;
    ui32 BuildIndexMaxBatchRows = 0;
    ui64 BuildIndexMaxBatchBytes = 0;
    ui32 BuildColumnsMaxBatchRows = 0;
    ui64 BuildColumnsMaxBatchBytes = 0;

    TDuration StatsMaxExecuteTime;
    TDuration StatsBatchTimeout;
    ui32 StatsMaxBatchSize = 0;
    absl::flat_hash_map<TTxState::ETxType, ui32> InFlightLimits;

    // time when we opened the batch
    bool TableStatsBatchScheduled = false;
    bool TablePersistStatsPending = false;
    TStatsQueue<TEvDataShard::TEvPeriodicTableStats> TableStatsQueue;

    TActorId StatsParserActorId;

    bool TopicStatsBatchScheduled = false;
    bool TopicPersistStatsPending = false;
    TStatsQueue<TEvPersQueue::TEvPeriodicTopicStats> TopicStatsQueue;

    bool SysViewsRosterUpdateStarted = false;
    bool LocalIndexMigrationStarted = false;
    TActorId LocalIndexMigratorId;
    TActorId IndexShadowDataRepairerId;

    TSet<TPathId> CleanDroppedPathsCandidates;
    TSet<TPathId> CleanDroppedSubDomainsCandidates;
    bool CleanDroppedPathsInFly = false;
    bool CleanDroppedPathsDisabled = true;
    bool CleanDroppedSubDomainsInFly = false;

    TTokenBucket DropBlockStoreVolumeRateLimiter;

    TActorId DelayedInitTenantDestination;
    TAutoPtr<TEvSchemeShard::TEvInitTenantSchemeShardResult> DelayedInitTenantReply;

    NExternalSource::IExternalSourceFactory::TPtr ExternalSourceFactory{NExternalSource::CreateExternalSourceFactory({})};

    struct TTablePartitionsFormatSweepState {
        enum class EStatus : ui8 {
            Idle = 0,
            Running,
            Paused,
        };
        EStatus Status = EStatus::Idle;
        bool TargetIsShardIdx = false;
        TDeque<TPathId> Queue;
        ui64 Done = 0;
        ui64 Skipped = 0;
    };
    TTablePartitionsFormatSweepState TablePartitionsFormatSweep;

    THolder<TEvSchemeShard::TEvModifySchemeTransactionResult> IgniteOperation(TEvSchemeShard::TEvModifySchemeTransaction& request, TProposeContext& context);
    bool ProcessOperationParts(
        const TVector<ISubOperation::TPtr>& parts,
        const TTxId& txId,
        const NKikimrScheme::TEvModifySchemeTransaction& record,
        bool prevProposeUndoSafe,
        TOperation::TPtr& operation,
        THolder<TEvSchemeShard::TEvModifySchemeTransactionResult>& response,
        TProposeContext& context);
    void AbortOperationPropose(const TTxId txId, TProposeContext& context);

    THolder<TEvDataShard::TEvProposeTransaction> MakeDataShardProposal(const TPathId& pathId, const TOperationId& opId,
        const TString& body, const TActorContext& ctx) const;
    THolder<TEvColumnShard::TEvProposeTransaction> MakeColumnShardProposal(const TPathId& pathId, const TOperationId& opId,
        const TMessageSeqNo& seqNo, const TString& body, const TActorContext& ctx, NKikimrTxColumnShard::ETransactionKind kind = NKikimrTxColumnShard::TX_KIND_SCHEMA) const;

    THolder<::NActors::IEventBase> MakeShardProposal(const TPath& path, const TOperationId& opId,
        const TMessageSeqNo& seqNo, const TString& body, const TActorContext& ctx) const;


    TPathId RootPathId() const {
        return MakeLocalId(TPathElement::RootPathId);
    }

    bool IsRootPathId(const TPathId& pId) const {
        return pId == RootPathId();
    }

    bool IsServerlessDomain(TSubDomainInfo::TPtr domainInfo) const {
        const auto& resourcesDomainId = domainInfo->GetResourcesDomainId();
        return !IsDomainSchemeShard && resourcesDomainId && resourcesDomainId != ParentDomainId;
    }

    bool IsServerlessDomain(const TPath& domain) const {
        return IsServerlessDomain(domain.DomainInfo());
    }

    bool IsServerlessDomainGlobal(TPathId domainPathId, TSubDomainInfo::TConstPtr domainInfo) const {
        const auto& resourcesDomainId = domainInfo->GetResourcesDomainId();
        return IsDomainSchemeShard && resourcesDomainId && resourcesDomainId != domainPathId;
    }

    bool IsTableInBackupCollection(TPathId tableId) const {
        return TableInBackupCollections.contains(tableId);
    }

    TPathId MakeLocalId(const TLocalPathId& localPathId) const {
        return TPathId(TabletID(), localPathId);
    }

    TShardIdx MakeLocalId(const TLocalShardIdx& localShardIdx) const {
        return TShardIdx(TabletID(), localShardIdx);
    }

    bool IsLocalId(const TPathId& pathId) const {
        return pathId.OwnerId == TabletID();
    }

    bool IsLocalId(const TShardIdx& shardIdx) const {
        return shardIdx.GetOwnerId() == TabletID();
    }

    TPathId GetCurrentSubDomainPathId() const {
        return RootPathId();
    }

    TPathId PeekNextPathId() const {
        return MakeLocalId(NextLocalPathId);
    }

    TPathId AllocatePathId() {
       TPathId next = PeekNextPathId();
       ++NextLocalPathId;
       return next;
    }

    TTxId GetCachedTxId(const TActorContext& ctx);
    void ReturnTxIdToCache(const TTxId txId);

    EAttachChildResult AttachChild(TPathElement::TPtr child);
    bool PathIsActive(TPathId pathId) const;

    // Transient sequence number that monotonically increases within SS tablet generation. It is included in events
    // sent from SS to DS and is used for deduplication.
    ui64 SchemeOpRound = 1;
    TMessageSeqNo StartRound(TTxState& state);// For SS -> DS propose events
    TMessageSeqNo NextRound();

    void Clear();
    void BreakTabletAndRestart(const TActorContext& ctx);

    bool IsSchemeShardConfigured() const;

    void InitializeTabletMigrations();

    ui64 Generation() const;

    void SubscribeConsoleConfigs(const TActorContext& ctx);
    void ApplyConsoleConfigs(const NKikimrConfig::TAppConfig& appConfig, const TActorContext& ctx);
    void ApplyConsoleConfigs(const NKikimrConfig::TFeatureFlags& featureFlags, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvConsoleConfigsTimeout::TPtr& ev, const TActorContext& ctx);

    void ConfigureStatsBatching(
        const NKikimrConfig::TSchemeShardConfig& config,
        const TActorContext &ctx);

    void ConfigureStatsOperations(
        const NKikimrConfig::TSchemeShardConfig& config,
        const TActorContext &ctx);


    void ConfigureCompactionQueues(
        const NKikimrConfig::TCompactionConfig& config,
        const TActorContext &ctx);

    void ConfigureBackgroundCompactionQueue(
        const NKikimrConfig::TCompactionConfig::TBackgroundCompactionConfig& config,
        const TActorContext &ctx);

    void ConfigureBorrowedCompactionQueue(
        const NKikimrConfig::TCompactionConfig::TBorrowedCompactionConfig& config,
        const TActorContext &ctx);

    void ConfigureForcedCompactionQueue(
        const NKikimrConfig::TCompactionConfig::TForcedCompactionConfig& config,
        const TActorContext &ctx);

    void ConfigureBackgroundCleaningQueue(
        const NKikimrConfig::TBackgroundCleaningConfig& config,
        const TActorContext &ctx);

    void ConfigureLoginProvider(
        const ::NKikimrProto::TAuthConfig& config,
        const TActorContext &ctx);

    void ConfigureAccountLockout(
        const ::NKikimrProto::TAuthConfig& config,
        const TActorContext &ctx);

    void ConfigureExternalSources(
        const NKikimrConfig::TQueryServiceConfig& config,
        const TActorContext& ctx);

    void ConfigureCondErase(const NKikimrConfig::TSchemeShardConfig& config, const TActorContext &ctx);

    void StartStopCompactionQueues();

    void WaitForTableProfiles(ui64 importId, ui32 itemIdx);
    void LoadTableProfiles(const NKikimrConfig::TTableProfilesConfig* config, const TActorContext& ctx);

    bool ApplyStorageConfig(const TStoragePools& storagePools,
                            const NKikimrSchemeOp::TStorageConfig& storageConfig,
                            TChannelsBindings& channelsBinding,
                            THashMap<TString, TVector<ui32>>& reverseBinding,
                            TStorageRoom& room,
                            TString& errorMsg);
    bool GetBindingsRooms(const TPathId domainId,
                          const NKikimrSchemeOp::TPartitionConfig& partitionConfig,
                          TVector<TStorageRoom>& rooms,
                          THashMap<ui32, ui32>& familyRooms,
                          TChannelsBindings& binding,
                          TString& errStr);

    /**
     * For each existing partition generates possible changes to channels
     * cand per-shard partition config based on an updated partitionConfig
     * for a table in the given domain.
     */
    bool GetBindingsRoomsChanges(
            const TPathId domainId,
            const TVector<TTableShardInfo*>& partitions,
            const NKikimrSchemeOp::TPartitionConfig& partitionConfig,
            TBindingsRoomsChanges& changes,
            TString& errStr);

    /**
     * Generates channels bindings for column shards based on the given storage config
     */
    bool GetOlapChannelsBindings(const TPathId domainId,
                                 const NKikimrSchemeOp::TColumnStorageConfig& channelsConfig,
                                 TChannelsBindings& channelsBindings,
                                 TString& errStr);

    bool IsStorageConfigLogic(const TTableInfo::TCPtr tableInfo) const;
    bool IsCompatibleChannelProfileLogic(const TPathId domainId, const TTableInfo::TCPtr tableInfo) const;
    bool GetChannelsBindings(const TPathId domainId, const TTableInfo::TCPtr tableInfo, TChannelsBindings& binding, TString& errStr)   const;

    bool ResolveTabletChannels(ui32 profileId, const TPathId domainId, TChannelsBindings& channelsBinding) const;
    bool ResolveRtmrChannels(const TPathId domainId, TChannelsBindings& channelsBinding) const;
    bool ResolveSolomonChannels(ui32 profileId, const TPathId domainId, TChannelsBindings& channelsBinding) const;
    bool ResolveSolomonChannels(const NKikimrSchemeOp::TKeyValueStorageConfig &config, const TPathId domainId, TChannelsBindings& channelsBinding) const;
    bool ResolvePqChannels(ui32 profileId, const TPathId domainId, TChannelsBindings& channelsBinding) const;
    bool ResolveChannelsByPoolKinds(
        const TVector<TStringBuf>& channelPoolKinds,
        const TPathId domainId,
        TChannelsBindings& channelsBinding) const;
    static void SetNbsChannelsParams(
        const google::protobuf::RepeatedPtrField<NKikimrBlockStore::TChannelProfile>& ecps,
        TChannelsBindings& channelsBinding);
    static void SetNfsChannelsParams(
        const google::protobuf::RepeatedPtrField<NKikimrFileStore::TChannelProfile>& ecps,
        TChannelsBindings& channelsBinding);
    static void SetPqChannelsParams(
        const google::protobuf::RepeatedPtrField<NKikimrPQ::TChannelProfile>& ecps,
        TChannelsBindings& channelsBinding);

    bool ResolveSubdomainsChannels(const TStoragePools& storagePools, TChannelsBindings& channelsBinding);

    using TChannelResolveDetails = std::function<bool (ui32 profileId,
                                                      const TChannelProfiles::TProfile& profile,
                                                      const TStoragePools& storagePools,
                                                      TChannelsBindings& channelsBinding)>;
    bool ResolveChannelCommon(ui32 profileId, const TPathId domainId, TChannelsBindings& channelsBinding, TChannelResolveDetails resolveDetails) const;
    static bool ResolveChannelsDetailsAsIs(ui32 /*profileId*/, const TChannelProfiles::TProfile& profile, const TStoragePools& storagePools, TChannelsBindings& channelsBinding);
    static bool TabletResolveChannelsDetails(ui32 profileId, const TChannelProfiles::TProfile& profile, const TStoragePools& storagePools, TChannelsBindings& channelsBinding);

    void ClearDescribePathCaches(const TPathElement::TPtr node, bool force = false);
    TString PathToString(TPathElement::TPtr item);
    NKikimrSchemeOp::TPathVersion  GetPathVersion(const TPath& pathEl) const;
    ui64 GetAliveChildren(TPathElement::TPtr pathEl, const std::optional<TPathElement::EPathType>& type = std::nullopt) const;

    const TTableInfo* GetMainTableForIndex(TPathId indexTableId) const;
    bool IsBackupTable(TPathId pathId) const;

    TPathId ResolvePathIdForDomain(TPathId pathId) const;
    TPathId ResolvePathIdForDomain(TPathElement::TPtr pathEl) const;
    TSubDomainInfo::TPtr ResolveDomainInfo(TPathId pathId) const;
    TSubDomainInfo::TPtr ResolveDomainInfo(TPathElement::TPtr pathEl) const;

    // Resolved SplitMergeSettings; refreshed by RecomputeSplitMergeSettings.
    const TSplitMergeSettings& GetSplitMergeSettings() const;

    // Per-knob provenance, computed on demand (render-time only);
    // indexes are ESplitMergeSetting.
    std::array<TSplitMergeProvenance, SplitMergeSettingsOverridableCount> ResolveSplitMergeSettingsSources() const;

    // Shared resolution of the split/merge settings from the node-level
    // controls, the config view and the main subdomain's stored overrides.
    // Provenance is filled only when requested.
    void ResolveSplitMergeSettings(
        TSplitMergeSettings& settings,
        std::array<TSplitMergeProvenance, SplitMergeSettingsOverridableCount>* sources) const;

    // Base-layer source label: the control value compared against the config
    // view and the registered default. ICB wins by definition when its value
    // differs from both; an equal value credits the layer below.
    static ESplitMergeSettingSource ResolveBaseControlSource(
        const TControlWrapper& control,
        const google::protobuf::Message* configSection,
        const google::protobuf::FieldDescriptor* configField);

    // For devui settings editor. ICB/config base values of the overridable settings.
    NKikimrDatabaseSettings::TSplitMergeSettings BuildBaseSplitMergeSettings() const;

    // Resolves SplitMergeSettings from the ICB/config base values and the
    // stored database-level overrides (main subdomain, RootPathId). Call
    // after any change of the stored settings, the node-level controls, the
    // console config or the EnableDatabaseLevelSettings flag.
    void RecomputeSplitMergeSettings();

    TPathId GetDomainKey(TPathElement::TPtr pathEl) const;
    TPathId GetDomainKey(TPathId pathId) const;

    const NKikimrSubDomains::TProcessingParams& SelectProcessingParams(TPathId id) const;
    const NKikimrSubDomains::TProcessingParams& SelectProcessingParams(TPathElement::TPtr pathEl) const;

    TTabletId SelectCoordinator(TTxId txId, TPathId pathId) const;
    TTabletId SelectCoordinator(TTxId txId, TPathElement::TPtr pathEl) const;

    bool CheckApplyIf(const NKikimrSchemeOp::TModifyScheme& scheme, TString& errStr, std::optional<TPathElement::EPathType> pathType = {});
    bool CheckLocks(const TPathId pathId, const TTxId lockTxId, TString& errStr) const;
    bool CheckLocks(const TPathId pathId, const NKikimrSchemeOp::TModifyScheme& scheme, TString& errStr) const;
    bool CheckInFlightLimit(TTxState::ETxType txType, TString& errStr, ui64 count = 1) const;
    bool CheckInFlightLimit(NKikimrSchemeOp::EOperationType opType, TString& errStr) const;
    bool CanCreateSingleSnapshot(const TPathId& tablePathId, TTxId txId, NKikimrScheme::EStatus& status, TString& errStr) const;

    // A table may hold several snapshots at once (e.g. a build snapshot and a vector-delta snapshot).
    bool HasTableSnapshot(const TPathId& tablePathId) const;
    bool HasTableSnapshot(const TPathId& tablePathId, TTxId txId) const;
    // Returns the only snapshot of a table. Only valid where exactly one snapshot
    // is guaranteed (e.g. the index impl table during unique-index validation).
    TTxId GetSingleTableSnapshot(const TPathId& tablePathId) const;
    void AddTableSnapshot(const TPathId& tablePathId, TTxId txId);
    void RemoveTableSnapshot(const TPathId& tablePathId, TTxId txId);

    TShardIdx ReserveShardIdxs(ui64 count);
    TShardIdx NextShardIdx(const TShardIdx& shardIdx, ui64 inc) const;
    template <typename T>
    TShardIdx RegisterShardInfo(T&& shardInfo) {
        return RegisterShardInfo(ReserveShardIdxs(1), std::forward<T>(shardInfo));
    }

    template <typename T>
    TShardIdx RegisterShardInfo(const TShardIdx& shardIdx, T&& shardInfo) {
        Y_ABORT_UNLESS(shardIdx.GetOwnerId() == TabletID());
        const auto localId = ui64(shardIdx.GetLocalId());
        Y_VERIFY_S(localId < NextLocalShardIdx, "shardIdx: " << shardIdx << " NextLocalShardIdx: " << NextLocalShardIdx);
        Y_VERIFY_S(!ShardInfos.contains(shardIdx), "shardIdx: " << shardIdx << " already registered");
        IncrementPathDbRefCount(shardInfo.PathId, "new shard created");
        ShardInfos.emplace(shardIdx, std::forward<T>(shardInfo));
        return shardIdx;
    }

    TTxState& CreateTx(TOperationId opId, TTxState::ETxType txType, TPathId targetPath, TPathId sourcePath = InvalidPathId);
    TTxState* FindTx(TOperationId opId);
    TTxState* FindTxSafe(TOperationId opId, const TTxState::ETxType& txType);
    void RemoveTx(const TActorContext &ctx, NIceDb::TNiceDb& db, TOperationId opId, TTxState* txState);
    static TPathElement::EPathState CalcPathState(TTxState::ETxType txType, TPathElement::EPathState oldState);

    TMaybe<NKikimrSchemeOp::TPartitionConfig> GetTablePartitionConfigWithAlterData(TPathId pathId) const;
    void DeleteSplitOp(TOperationId txId, TTxState& txState);
    bool ShardIsUnderSplitMergeOp(const TShardIdx& idx) const;

    THashSet<TShardIdx> CollectAllShards(const THashSet<TPathId>& paths) const;
    void ExamineTreeVFS(TPathId nodeId, std::function<void(TPathElement::TPtr)> func, const TActorContext& ctx);
    THashSet<TPathId> ListSubTree(TPathId subdomain_root, const TActorContext& ctx);
    THashSet<TTxId> GetRelatedTransactions(const THashSet<TPathId>& paths, const TActorContext &ctx);

    void MarkAsDropping(TPathElement::TPtr node, TTxId txId, const TActorContext& ctx);
    void MarkAsDropping(const THashSet<TPathId>& paths, TTxId txId, const TActorContext& ctx);

    void UncountNode(TPathElement::TPtr node);
    void MarkAsMigrated(TPathElement::TPtr node, const TActorContext& ctx);

    void DropNode(TPathElement::TPtr node, TStepId step, TTxId txId, NIceDb::TNiceDb& db, const TActorContext& ctx);
    void DropPaths(const THashSet<TPathId>& paths, TStepId step, TTxId txId, NIceDb::TNiceDb& db, const TActorContext& ctx);

    void DoShardsDeletion(const THashSet<TShardIdx>& shardIdx, const TActorContext& ctx);
    void DoDeleteSystemShards(const THashSet<TShardIdx>& shards, const TActorContext& ctx);

    void SetPartitioning(TPathId pathId, const std::vector<TShardIdx>& partitioning);
    void SetPartitioning(TPathId pathId, TOlapStoreInfo::TPtr storeInfo);
    void SetPartitioning(TPathId pathId, TColumnTableInfo::TPtr tableInfo);
    void SetPartitioning(TPathId pathId, TTableInfo::TPtr tableInfo, TVector<TTableShardInfo>&& newPartitioning);
    // MoveTable: same physical shards, new path — preserves Stats, enqueues compaction.
    void MovePartitioning(TPathId pathId, TTableInfo::TPtr tableInfo, TVector<TTableShardInfo>&& newPartitioning);
    // CopyTable: all-new shard IDs — calls OnShardRemoved for old shards, rebuilds Stats.
    void CopyPartitioning(TPathId pathId, TTableInfo::TPtr tableInfo, TVector<TTableShardInfo>&& newPartitioning);
    void ApplySplitMerge(
        TPathId pathId,
        TTableInfo::TPtr tableInfo,
        TVector<TTableShardInfo>&& dstPartitions,
        const TVector<TShardIdx>& removedShards,
        ui64 splitStartIdx,
        bool trackSplitMergeDemand,
        bool loadSplitLineage
    );
    void OnShardRemoved(const TShardIdx& shardIdx);
    auto BuildStatsForCollector(TPathId tableId, TShardIdx shardIdx, TTabletId datashardId, ui32 followerId,
        TMaybe<ui32> nodeId, TMaybe<ui64> startTime, const TPartitionStats& stats, const TActorContext& ctx);

    bool ReadSysValue(NIceDb::TNiceDb& db, ui64 sysTag, TString& value, TString defValue = TString());
    bool ReadSysValue(NIceDb::TNiceDb& db, ui64 sysTag, ui64& value, ui64 defVal = 0);

    void AcquireOwnDbRef(const TPathId& pathId, TRefLabel reason);
    void ReleaseOwnDbRef(const TPathId& pathId);
    void IncrementPathDbRefCount(const TPathId& pathId, const TStringBuf& debug = TStringBuf());
    void DecrementPathDbRefCount(const TPathId& pathId, const TStringBuf& debug = TStringBuf());

    // Debug-only: assert every self-ref map is consistent with PathsById.
    void DebugCheckDbRefIntegrity() const;

    // incompatible changes
    void BumpIncompatibleChanges(NIceDb::TNiceDb& db, ui64 incompatibleChange);

    // path
    void PersistPath(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistRemovePath(NIceDb::TNiceDb& db, const TPathElement::TPtr path);
    void PersistLastTxId(NIceDb::TNiceDb& db, const TPathElement::TPtr path);
    void PersistPathDirAlterVersion(NIceDb::TNiceDb& db, const TPathElement::TPtr path);
    void PersistACL(NIceDb::TNiceDb& db, const TPathElement::TPtr path);
    void PersistOwner(NIceDb::TNiceDb& db, const TPathElement::TPtr path);
    void PersistCreateTxId(NIceDb::TNiceDb& db, const TPathId pathId, TTxId txId);
    void PersistCreateStep(NIceDb::TNiceDb& db, const TPathId pathId, TStepId step);
    void PersistDropStep(NIceDb::TNiceDb& db, const TPathId pathId, TStepId step, TOperationId opId);

    // user attrs
    void PersistAlterUserAttributes(NIceDb::TNiceDb& db, TPathId pathId);
    void ApplyAndPersistUserAttrs(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistUserAttributes(NIceDb::TNiceDb& db, TPathId pathId, TUserAttributes::TPtr oldAttrs, TUserAttributes::TPtr alterAttrs);
    void PersistRemoveUserAttributesAlter(NIceDb::TNiceDb& db, TPathElement::TPtr pathElement);

    // table index
    void PersistTableIndex(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistTableIndexAlterData(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistTableIndexAlterVersion(NIceDb::TNiceDb& db, const TPathId& pathId, const TTableIndexInfo::TPtr indexInfo);

    // cdc stream
    void PersistCdcStream(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistCdcStreamAlterData(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistRemoveCdcStream(NIceDb::TNiceDb& db, const TPathId& tableId);

    static void PersistTxMinStep(NIceDb::TNiceDb& db, const TOperationId opId, TStepId minStep);
    void PersistRemoveTx(NIceDb::TNiceDb& db, const TOperationId opId, const TTxState& txState);
    void PersistTable(NIceDb::TNiceDb &db, const TPathId pathId);
    void PersistChannelsBinding(NIceDb::TNiceDb& db, const TShardIdx shardId, const TChannelsBindings& bindedChannels);
    void PersistTablePartitioning(NIceDb::TNiceDb &db, const TPathId pathId, const TTableInfo::TPtr tableInfo, ui64 startIdx = 0);
    void PersistTablePartitioningVersion(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo);
    void PersistTablePartitioningDeletion(NIceDb::TNiceDb& db, const TPathId tableId, const TTableInfo::TPtr tableInfo, ui64 startIdx = 0);
    // O(k) helpers for the ByShardIdx-format fast path; called before/after ApplySplitMerge.
    void PersistTablePartitioningByShardIdxDelete(NIceDb::TNiceDb& db, const TPathId tableId, const TTableInfo::TPtr tableInfo, const TVector<TShardIdx>& srcShardIdxs);
    void PersistTablePartitioningByShardIdxInsert(NIceDb::TNiceDb& db, const TPathId tableId, const TTableInfo::TPtr tableInfo, ui64 srcFirstIdx, ui64 kAdded);
    void PersistTablePartitionCondErase(NIceDb::TNiceDb& db, const TPathId& pathId, const TTableShardInfo* partition, const TTableInfo::TPtr tableInfo);
    // Two row writers, one per backing schema table. PartitionsInShardIdxFormat
    // selects which one is used; the dispatchers below hide that choice.
    void PersistTablePartitionStatsByPosition(NIceDb::TNiceDb& db, const TPathId& tableId, ui64 partitionId, const TPartitionStats& stats);
    void PersistTablePartitionStatsByShardIdx(NIceDb::TNiceDb& db, const TPathId& tableId, const TShardIdx& shardIdx, const TPartitionStats& stats);
    // One partition (looks up stats in tableInfo).
    void PersistTablePartitionStats(NIceDb::TNiceDb& db, const TPathId& tableId, const TShardIdx& shardIdx, const TTableInfo::TPtr tableInfo);
    // All partitions starting at startIdx.
    void PersistAllTablePartitionStats(NIceDb::TNiceDb& db, const TPathId& tableId, const TTableInfo::TPtr tableInfo, ui64 startIdx = 0);
    // Rewrite all partition rows in the format selected by `shardIdxFormat`, deleting the alternative-format rows in the same tx.
    void PersistTablePartitioningInFormat(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, bool shardIdxFormat);
    void PersistTableCreated(NIceDb::TNiceDb& db, const TPathId tableId);
    void PersistTableAlterVersion(NIceDb::TNiceDb &db, const TPathId pathId, const TTableInfo::TPtr tableInfo);
    void PersistClearAlterTableFull(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistTableFinishColumnBuilding(NIceDb::TNiceDb& db, const TPathId pathId, const TTableInfo::TPtr tableInfo, ui64 colId);
    void PersistTableIsRestore(NIceDb::TNiceDb &db, const TPathId pathId, const TTableInfo::TPtr tableInfo);
    void PersistTableIsRestore(NIceDb::TNiceDb &db, const TPathId pathId, const TColumnTableInfo::TPtr tableInfo);
    void PersistTableAltered(NIceDb::TNiceDb &db, const TPathId pathId, const TTableInfo::TPtr tableInfo);
    void PersistAddAlterTable(NIceDb::TNiceDb& db, TPathId pathId, const TTableInfo::TAlterDataPtr alter);
    void PersistPersQueueGroup(NIceDb::TNiceDb &db, TPathId pathId, const TTopicInfo::TPtr);
    void PersistPersQueueGroupStats(NIceDb::TNiceDb &db, const TPathId pathId, const TTopicStats& stats);
    void PersistRemovePersQueueGroup(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistAddPersQueueGroupAlter(NIceDb::TNiceDb &db, TPathId pathId, const TTopicInfo::TPtr);
    void PersistRemovePersQueueGroupAlter(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistPersQueue(NIceDb::TNiceDb &db, TPathId pathId, TShardIdx shardIdx, const TTopicTabletInfo::TTopicPartitionInfo& partitionInfo);
    void PersistRemovePersQueue(NIceDb::TNiceDb &db, TPathId pathId, ui32 pqId);
    void PersistRtmrVolume(NIceDb::TNiceDb &db, TPathId pathId, const TRtmrVolumeInfo::TPtr rtmrVol);
    void PersistRemoveRtmrVolume(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistSolomonVolume(NIceDb::TNiceDb &db, TPathId pathId, const TSolomonVolumeInfo::TPtr rtmrVol);
    void PersistRemoveSolomonVolume(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistAlterSolomonVolume(NIceDb::TNiceDb &db, TPathId pathId, const TSolomonVolumeInfo::TPtr rtmrVol);
    static void PersistAddTxDependency(NIceDb::TNiceDb& db, const TTxId parentOpId, TTxId txId);
    static void PersistRemoveTxDependency(NIceDb::TNiceDb& db, TTxId opId, TTxId dependentOpId);
    void PersistUpdateTxShard(NIceDb::TNiceDb& db, TOperationId txId, TShardIdx shardIdx, ui32 operation);
    void PersistRemoveTxShard(NIceDb::TNiceDb& db, TOperationId txId, TShardIdx shardIdx);
    void PersistShardMapping(NIceDb::TNiceDb& db, TShardIdx shardIdx, TTabletId tabletId, TPathId pathId, TTxId txId, TTabletTypes::EType type);
    void PersistAdoptedShardMapping(NIceDb::TNiceDb& db, TShardIdx shardIdx, TTabletId tabletId, ui64 prevOwner, TLocalShardIdx prevShardIdx);
    void PersistShardPathId(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId);
    void PersistDeleteAdopted(NIceDb::TNiceDb& db, TShardIdx shardIdx);
    void PersistAddSharedShard(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId);
    void PersistRemoveSharedShard(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId);
    void PersistSharedShardTx(NIceDb::TNiceDb& db, TShardIdx shardIdx, TPathId pathId, TTxId txId);

    void PersistSnapshotTable(NIceDb::TNiceDb& db, const TTxId snapshotId, const TPathId tableId);
    void PersistSnapshotStepId(NIceDb::TNiceDb& db, const TTxId snapshotId, const TStepId stepId);
    void PersistDropSnapshot(NIceDb::TNiceDb& db, const TTxId snapshotId, const TPathId tableId);
    void PersistLongLock(NIceDb::TNiceDb& db, const TTxId lockId, const TPathId pathId);
    void PersistUnLock(NIceDb::TNiceDb& db, const TPathId pathId);

    void PersistTxState(NIceDb::TNiceDb& db, const TOperationId opId);
    void ChangeTxState(NIceDb::TNiceDb& db, const TOperationId opId, TTxState::ETxState newState);
    void PersistCancelTx(NIceDb::TNiceDb& db, const TOperationId opId, const TTxState& txState);
    void PersistTxPlanStep(NIceDb::TNiceDb& db, TOperationId opId, TStepId step);


    void PersistShardTx(NIceDb::TNiceDb& db, TShardIdx shardIdx, TTxId txId);
    void PersistUpdateNextPathId(NIceDb::TNiceDb& db) const;
    void PersistUpdateNextShardIdx(NIceDb::TNiceDb& db) const;
    void BumpDatabaseSchemaVersion(NIceDb::TNiceDb& db);
    void PersistParentDomain(NIceDb::TNiceDb& db, TPathId parentDomain) const;
    void PersistParentDomainEffectiveACL(NIceDb::TNiceDb& db, const TString& owner, const TString& effectiveACL, ui64 effectiveACLVersion) const;
    void PersistShardsToDelete(NIceDb::TNiceDb& db, const THashSet<TShardIdx>& shardsIdxs);
    void PersistSystemShardsToDelete(NIceDb::TNiceDb& db, const THashSet<TShardIdx>& shardsIdxs);
    void PersistShardDeleted(NIceDb::TNiceDb& db, TShardIdx shardIdx, const TChannelsBindings& bindedChannels);
    void PersistUnknownShardDeleted(NIceDb::TNiceDb& db, TShardIdx shardIdx);
    void PersistTxShardStatus(NIceDb::TNiceDb& db, TOperationId opId, TShardIdx shardIdx, const TTxState::TShardStatus& status);
    void PersistBackupSettings(NIceDb::TNiceDb& db, TPathId pathId, const NKikimrSchemeOp::TBackupTask& settings);
    void PersistBackupDone(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistCompletedBackupRestore(NIceDb::TNiceDb& db, TTxId txId, const TTxState& txState, const TTableInfo::TBackupRestoreResult& info, TTableInfo::TBackupRestoreResult::EKind kind);
    void PersistCompletedBackup(NIceDb::TNiceDb& db, TTxId txId, const TTxState& txState, const TTableInfo::TBackupRestoreResult& backupInfo);
    void PersistCompletedRestore(NIceDb::TNiceDb& db, TTxId txId, const TTxState& txState, const TTableInfo::TBackupRestoreResult& restoreInfo);
    void PersistSchemeLimits(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainSchemeLimitsAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistStoragePools(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomain(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistRemoveSubDomain(NIceDb::TNiceDb& db, const TPathId& pathId);
    void PersistSubDomainVersion(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainDeclaredSchemeQuotas(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainDatabaseQuotas(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainState(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainSchemeQuotas(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainSecurityStateVersion(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainPrivateShards(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistDeleteSubDomainAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainAuditSettings(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainAuditSettingsAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainDatabaseSettings(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainServerlessComputeResourcesMode(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainServerlessComputeResourcesModeAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainTablesMetricsLevel(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistSubDomainTablesMetricsLevelAlter(NIceDb::TNiceDb& db, const TPathId& pathId, const TSubDomainInfo& subDomain);
    void PersistKesusInfo(NIceDb::TNiceDb& db, TPathId pathId, const TKesusInfo::TPtr);
    void PersistKesusVersion(NIceDb::TNiceDb& db, TPathId pathId, const TKesusInfo::TPtr);
    void PersistAddKesusAlter(NIceDb::TNiceDb& db, TPathId pathId, const TKesusInfo::TPtr);
    void PersistRemoveKesusAlter(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistRemoveKesusInfo(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistRemoveTableIndex(NIceDb::TNiceDb& db, TPathId tableId);
    void PersistRemoveTable(NIceDb::TNiceDb& db, TPathId tableId, const TActorContext& ctx);
    void ClearBackupRestoreHistory(NIceDb::TNiceDb& db, TPathId pathId, const TMap<TTxId, TTableInfo::TBackupRestoreResult>& history);
    void PersistRevertedMigration(NIceDb::TNiceDb& db, TPathId pathId, TTabletId abandonedSchemeShardId);
    void UpdateDiskSpaceUsage(NIceDb::TNiceDb& db, TPathId pathId, const TPartitionStats& newPartitionStats, const TPartitionStats& oldPartitionStats, const TActorContext &ctx);

    // BlockStore
    void PersistBlockStorePartition(NIceDb::TNiceDb& db, TPathId pathId, ui32 partitionId, TShardIdx shardIdx, ui64 version);
    void PersistBlockStoreVolume(NIceDb::TNiceDb& db, TPathId pathId, const TBlockStoreVolumeInfo::TPtr);
    void PersistBlockStoreVolumeMountToken(NIceDb::TNiceDb& db, TPathId pathId, const TBlockStoreVolumeInfo::TPtr volume);
    void PersistAddBlockStoreVolumeAlter(NIceDb::TNiceDb& db, TPathId pathId, const TBlockStoreVolumeInfo::TPtr);
    void PersistRemoveBlockStoreVolumeAlter(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistRemoveBlockStorePartition(NIceDb::TNiceDb& db, TPathId pathId, ui32 partitionId);
    void PersistRemoveBlockStoreVolume(NIceDb::TNiceDb& db, TPathId pathId);

    // FileStore
    void PersistFileStoreInfo(NIceDb::TNiceDb& db, TPathId pathId, const TFileStoreInfo::TPtr);
    void PersistAddFileStoreAlter(NIceDb::TNiceDb& db, TPathId pathId, const TFileStoreInfo::TPtr);
    void PersistRemoveFileStoreAlter(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistRemoveFileStoreInfo(NIceDb::TNiceDb& db, TPathId pathId);

    // OlapStore
    void PersistOlapStore(NIceDb::TNiceDb& db, TPathId pathId, const TOlapStoreInfo& storeInfo, bool isAlter = false);
    void PersistOlapStoreRemove(NIceDb::TNiceDb& db, TPathId pathId, bool isAlter = false);
    void PersistOlapStoreAlter(NIceDb::TNiceDb& db, TPathId pathId, const TOlapStoreInfo& storeInfo);
    void PersistOlapStoreAlterRemove(NIceDb::TNiceDb& db, TPathId pathId);

    // ColumnTable
    void PersistColumnTable(NIceDb::TNiceDb& db, TPathId pathId, const TColumnTableInfo& tableInfo, bool isAlter = false);
    void PersistColumnTableRemove(NIceDb::TNiceDb& db, TPathId pathId, const TActorContext &ctx, bool skipStatsUpdate = false);
    void PersistColumnTableAlter(NIceDb::TNiceDb& db, TPathId pathId, const TColumnTableInfo& tableInfo);
    void PersistColumnTableAlterRemove(NIceDb::TNiceDb& db, TPathId pathId);

    // Sequence
    void PersistSequence(NIceDb::TNiceDb& db, TPathId pathId, const TSequenceInfo& sequenceInfo);
    void PersistSequence(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistSequenceRemove(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistSequenceAlter(NIceDb::TNiceDb& db, TPathId pathId, const TSequenceInfo& sequenceInfo);
    void PersistSequenceAlter(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistSequenceAlterRemove(NIceDb::TNiceDb& db, TPathId pathId);

    // Replication
    void PersistReplication(NIceDb::TNiceDb& db, TPathId pathId, const TReplicationInfo& replicationInfo);
    void PersistReplicationRemove(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistReplicationAlter(NIceDb::TNiceDb& db, TPathId pathId, const TReplicationInfo& replicationInfo);
    void PersistReplicationAlterRemove(NIceDb::TNiceDb& db, TPathId pathId);

    // BlobDepot
    void PersistBlobDepot(NIceDb::TNiceDb& db, TPathId pathId, const TBlobDepotInfo& blobDepotInfo);

    void PersistAddTableShardPartitionConfig(NIceDb::TNiceDb& db, TShardIdx shardIdx, const NKikimrSchemeOp::TPartitionConfig& config);

    void PersistPublishingPath(NIceDb::TNiceDb& db, TTxId txId, TPathId pathId, ui64 version);
    void PersistRemovePublishingPath(NIceDb::TNiceDb& db, TTxId txId, TPathId pathId, ui64 version);


    void PersistInitState(NIceDb::TNiceDb& db);

    void PersistStorageBillingTime(NIceDb::TNiceDb& db);

    // ExternalTable
    void PersistExternalTable(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistExternalTable(NIceDb::TNiceDb &db, TPathId pathId, const TExternalTableInfo::TPtr externalTable);
    void PersistRemoveExternalTable(NIceDb::TNiceDb& db, TPathId pathId);

    // ExternalDataSource
    void PersistExternalDataSource(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistExternalDataSource(NIceDb::TNiceDb &db, TPathId pathId, const TExternalDataSourceInfo::TPtr externalDataSource);
    void PersistRemoveExternalDataSource(NIceDb::TNiceDb& db, TPathId pathId);
    void AddExternalDataSourceReference(TPathId pathId, const TPath& referrer);
    void RemoveExternalDataSourceReference(TPathId pathId, TPathId referrer);
    void PersistExternalDataSourceReference(NIceDb::TNiceDb &db, TPathId pathId, const TPath& referrer);
    void PersistRemoveExternalDataSourceReference(NIceDb::TNiceDb &db, TPathId pathId, TPathId referrer);

    void PersistView(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistRemoveView(NIceDb::TNiceDb& db, TPathId pathId);

    // ResourcePool
    void PersistResourcePool(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistResourcePool(NIceDb::TNiceDb& db, TPathId pathId, const TResourcePoolInfo::TPtr resourcePool);
    void PersistRemoveResourcePool(NIceDb::TNiceDb& db, TPathId pathId);

    // BackupCollection
    void PersistBackupCollection(NIceDb::TNiceDb& db, TPathId pathId, const TBackupCollectionInfo::TPtr backupCollection);
    void PersistRemoveBackupCollection(NIceDb::TNiceDb& db, TPathId pathId);
    void RegisterBackupCollectionTables(const TBackupCollectionInfo::TPtr& collection);
    void UnregisterBackupCollectionTables(const TBackupCollectionInfo::TPtr& collection);

    // SysView
    void PersistSysView(NIceDb::TNiceDb &db, TPathId pathId);
    void PersistRemoveSysView(NIceDb::TNiceDb& db, TPathId pathId);

    // StreamingQuery
    void PersistStreamingQuery(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistRemoveStreamingQuery(NIceDb::TNiceDb& db, TPathId pathId);
    void ResumeStreamingQueriesOperations(const TVector<TPathId>& ids);

    // TestShardSet
    void PersistTestShardSet(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistRemoveTestShardSet(NIceDb::TNiceDb& db, TPathId pathId);

    void PersistLongIncrementalRestoreOp(NIceDb::TNiceDb& db, const NKikimrSchemeOp::TLongIncrementalRestoreOp& op);
    void PersistRemoveLongIncrementalRestoreOp(NIceDb::TNiceDb& db, ui64 operationId);
    void PersistIncrementalRestoreItem(NIceDb::TNiceDb& db, ui64 operationId, const TIncrementalRestoreState::TItem& item);
    void PersistRemoveIncrementalRestoreItem(NIceDb::TNiceDb& db, ui64 operationId, ui32 itemSeq);

    // Secret
    void PersistSecret(NIceDb::TNiceDb& db, TPathId pathId, const TSecretInfo& secretInfo);
    void PersistSecret(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistSecretRemove(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistSecretAlter(NIceDb::TNiceDb& db, TPathId pathId, const TSecretInfo& secretInfo);
    void PersistSecretAlter(NIceDb::TNiceDb& db, TPathId pathId);
    void PersistSecretAlterRemove(NIceDb::TNiceDb& db, TPathId pathId);

    TTabletId GetGlobalHive() const;

    enum class EHiveSelection : uint8_t {
        ANY,
        IGNORE_TENANT,
    };

    TTabletId ResolveHive(TPathId pathId, EHiveSelection selection) const;
    TTabletId ResolveHive(TPathId pathId) const;
    TTabletId ResolveHive(TShardIdx shardIdx) const;
    TShardIdx GetShardIdx(TTabletId tabletId) const;
    TShardIdx MustGetShardIdx(TTabletId tabletId) const;
    TTabletTypes::EType GetTabletType(TTabletId tabletId) const;

    struct TTxMonitoring;
    //OnRenderAppHtmlPage

    struct TTxMoveShardToStoragePool;
    NTabletFlatExecutor::ITransaction* CreateTxMoveShardToStoragePool(TEvPrivate::TEvMoveShardToStoragePool::TPtr& ev);
    void Handle(TEvPrivate::TEvMoveShardToStoragePool::TPtr& ev, const TActorContext& ctx);

    struct TTxInit;
    NTabletFlatExecutor::ITransaction* CreateTxInit();

    struct TTxInitRoot;
    NTabletFlatExecutor::ITransaction* CreateTxInitRoot();

    struct TTxInitRootCompatibility;
    NTabletFlatExecutor::ITransaction* CreateTxInitRootCompatibility(TEvSchemeShard::TEvInitRootShard::TPtr &ev);

    struct TTxInitTenantSchemeShard;
    NTabletFlatExecutor::ITransaction* CreateTxInitTenantSchemeShard(TEvSchemeShard::TEvInitTenantSchemeShard::TPtr &ev);

    struct TActivationOpts {
        TSideEffects::TPublications DelayPublications;
        TVector<ui64> ExportIds;
        TVector<ui64> ImportsIds;
        TVector<TPathId> CdcStreamScans;
        TVector<TPathId> TablesToClean;
        TVector<TPathId> TablesWithShadowData;
        TDeque<TPathId> BlockStoreVolumesToClean;
        TVector<TPathId> RestoreTablesToUnmark;
        TVector<ui64> IncrementalBackupIds;
        TVector<ui64> FullBackupIds;
        TVector<TPathId> StreamingQueriesOperations;
    };

    void SubscribeToTempTableOwners();

    void CollectSysViewUpdates(const TActorContext& ctx);

    void CollectLocalIndexMigrations(const TActorContext& ctx);

    void StartIndexShadowDataRepair(const TActorContext& ctx, TVector<TPathId>&& paths);

    void ActivateAfterInitialization(const TActorContext& ctx, TActivationOpts&& opts);

    struct TTxInitPopulator;
    NTabletFlatExecutor::ITransaction* CreateTxInitPopulator(TSideEffects::TPublications&& publications);

    struct TTxInitSchema;
    NTabletFlatExecutor::ITransaction* CreateTxInitSchema();

    struct TTxUpgradeSchema;
    NTabletFlatExecutor::ITransaction* CreateTxUpgradeSchema();

    struct TTxCleanTables;
    NTabletFlatExecutor::ITransaction* CreateTxCleanTables(TVector<TPathId> tablesToClean);

    struct TTxCleanBlockStoreVolumes;
    NTabletFlatExecutor::ITransaction* CreateTxCleanBlockStoreVolumes(TDeque<TPathId>&& blockStoreVolumes);

    struct TTxCleanDroppedPaths;
    NTabletFlatExecutor::ITransaction* CreateTxCleanDroppedPaths();

    void ScheduleCleanDroppedPaths();
    void Handle(TEvPrivate::TEvCleanDroppedPaths::TPtr& ev, const TActorContext& ctx);

    struct TTxUnmarkRestoreTables;
    NTabletFlatExecutor::ITransaction* CreateTxUnmarkRestoreTables(TVector<TPathId>&& tablesToUnmark);

    void EnqueueBackgroundCompaction(const TShardIdx& shardIdx, const TPartitionStats& stats);
    void UpdateBackgroundCompaction(const TShardIdx& shardIdx, const TPartitionStats& stats);
    bool RemoveBackgroundCompaction(const TShardIdx& shardIdx);

    void EnqueueBorrowedCompaction(const TShardIdx& shardIdx);
    void RemoveBorrowedCompaction(const TShardIdx& shardIdx);

    void EnqueueBackgroundCleaning(const TPathId& pathId);
    void RemoveBackgroundCleaning(const TPathId& pathId);
    std::optional<TTempDirInfo> ResolveTempDirInfo(const TPathId& pathId);

    void UpdateShardMetrics(const TShardIdx& shardIdx, const TPartitionStats& newStats, TInstant now);
    void RemoveShardMetrics(const TShardIdx& shardIdx);

    // --- Split/merge candidacy memory (EnableSplitMergeDemandTracking). All no-ops when the flag is off. ---
    // The Record* family is per-direction: each entry point names the direction explicitly
    // instead of taking a boolean, so a call site where the direction is not (yet) known
    // is visible as such. All take (pathId, table, shardIdx, ...).
    // Record that a partition became a split/merge candidate this stats cycle.
    void RecordSplitDemand(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx, bool byLoad, TInstant now);
    void RecordMergeDemand(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx, bool byLoad, TInstant now);
    // Record that a wanted split/merge was deferred (blocked); enqueues the table for fair re-eval.
    // `demandTracking` must be the caller's tx-level snapshot of EnableSplitMergeDemandTracking
    // (not re-read here): the flag is reloadable at runtime, and re-reading it inside this
    // function could disagree with the snapshot the caller used to decide whether to call at
    // all, desyncing the deferral counters from the fair-revisit enqueue decision.
    void RecordSplitDeferral(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx,
        TPartitionSplitMergeState::EDeferralReason reason, TInstant now, bool demandTracking);
    void RecordMergeDeferral(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx,
        TPartitionSplitMergeState::EDeferralReason reason, TInstant now, bool demandTracking);
    // Record that a split/merge actually fired for a partition (clears its "stuck" counters).
    void RecordSplitApplied(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx, TInstant now);
    void RecordMergeApplied(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx, TInstant now);
    // Shared per-direction bodies (direction passed explicitly; a re-deferral with a
    // changed direction corrects the aggregate counts).
    void RecordSplitMergeDeferralImpl(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx,
        bool wantsSplit, TPartitionSplitMergeState::EDeferralReason reason, TInstant now, bool demandTracking);
    void RecordSplitMergeAppliedImpl(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx,
        bool wasSplit, TInstant now);
    // Drop a partition from the deferred set, keeping per-table aggregate and global totals consistent.
    void RemoveDeferredPartition(const TPathId& pathId, TTableInfo& table, const TShardIdx& shardIdx);
    // Set the COUNTER_PARTITIONS_* / COUNTER_TABLES_WITH_DEFERRED_SPLIT_MERGE sensors from the totals.
    void UpdateSplitMergeCounters();
    // Zero the split/merge gauges (used when EnableSplitMergeDemandTracking is off).
    void ResetSplitMergeCounters();

    // --- Always-on split/merge demand observability (independent of the feature flags). ---
    // Monotonic counters at the same decision points the Record* family uses, so the
    // demand pressure is measurable with the feature off (the A/B baseline). Observation only.
    // Note: a stats cycle detected split/merge demand for a partition.
    void NoteSplitDemandDetected();
    void NoteMergeDemandDetected();
    // Note a slot-limit deferral (direction is not evaluated at the deferral stage).
    void NoteSplitMergeDeferral();

    // --- Cross-table fair scheduler (EnableSplitMergeFairScheduling). ---
    bool IsSplitMergeFairSchedulingEnabled(bool demandTracking) const {
        return demandTracking && ui64(SplitMergeSettings.EnableSplitMergeFairScheduling) != 0;
    }
    // Append a table to the round-robin re-eval queue (once, guarded by QueuedForRevisit) and ensure a
    // single TEvRevisitSplitMerge is in flight.
    void EnqueueSplitMergeRevisit(const TPathId& pathId, TTableInfo& table, const TActorContext& ctx, bool demandTracking);
    void ScheduleSplitMergeRevisit(const TActorContext& ctx);

    NOperationQueue::EStartStatus StartBackgroundCompaction(const TShardCompactionInfo& info);
    void OnBackgroundCompactionTimeout(const TShardCompactionInfo& info);
    void UpdateBackgroundCompactionQueueMetrics();
    void HandleBackgroundCompactionResult(TEvDataShard::TEvCompactTableResult::TPtr &ev, const TActorContext &ctx);

    NOperationQueue::EStartStatus StartBorrowedCompaction(const TShardIdx& shardIdx);
    void OnBorrowedCompactionTimeout(const TShardIdx& shardIdx);
    void BorrowedCompactionHandleDisconnect(TTabletId tabletId, const TActorId& clientId);
    void UpdateBorrowedCompactionQueueMetrics();

    NOperationQueue::EStartStatus StartBackgroundCleaning(const TPathId& pathId);
    bool ContinueBackgroundCleaning(const TPathId& pathId);
    void OnBackgroundCleaningTimeout(const TPathId& pathId);
    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext& ctx);
    bool CheckOwnerUndelivered(TEvents::TEvUndelivered::TPtr& ev);
    void RetryNodeSubscribe(ui32 nodeId);
    void Handle(TEvPrivate::TEvRetryNodeSubscribe::TPtr& ev, const TActorContext& ctx);
    void HandleBackgroundCleaningTransactionResult(
        TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& result);
    void HandleBackgroundCleaningCompletionResult(const TTxId& txId);
    void CleanBackgroundCleaningState(const TPathId& pathId);
    void ClearTempDirsState();

    struct TTxCleanDroppedSubDomains;
    NTabletFlatExecutor::ITransaction* CreateTxCleanDroppedSubDomains();

    void ScheduleCleanDroppedSubDomains();
    void Handle(TEvPrivate::TEvCleanDroppedSubDomains::TPtr& ev, const TActorContext& ctx);

    struct TTxFixBadPaths;
    NTabletFlatExecutor::ITransaction* CreateTxFixBadPaths();

    struct TTxPublishTenantAsReadOnly;
    NTabletFlatExecutor::ITransaction* CreateTxPublishTenantAsReadOnly(TEvSchemeShard::TEvPublishTenantAsReadOnly::TPtr &ev);

    struct TTxPublishTenant;
    NTabletFlatExecutor::ITransaction* CreateTxPublishTenant(TEvSchemeShard::TEvPublishTenant::TPtr &ev);

    struct TTxMigrate;
    NTabletFlatExecutor::ITransaction* CreateTxMigrate(TEvSchemeShard::TEvMigrateSchemeShard::TPtr &ev);

    struct TTxDescribeScheme;
    NTabletFlatExecutor::ITransaction* CreateTxDescribeScheme(TEvSchemeShard::TEvDescribeScheme::TPtr &ev);

    struct TTxNotifyCompletion;
    NTabletFlatExecutor::ITransaction* CreateTxNotifyTxCompletion(TEvSchemeShard::TEvNotifyTxCompletion::TPtr &ev);

    struct TTxDeleteTabletReply;
    NTabletFlatExecutor::ITransaction* CreateTxDeleteTabletReply(TEvHive::TEvDeleteTabletReply::TPtr& ev);

    class TTxProgressIncrementalRestore;
    class TTxProgressIncrementalRestoreAllocateResult;
    class TTxIncrementalRestoreShardProgress;
    NTabletFlatExecutor::ITransaction* CreateTxProgressIncrementalRestore(ui64 operationId);
    NTabletFlatExecutor::ITransaction* CreateTxProgressIncrementalRestoreAllocateResult(
        TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev);

    struct TTxShardStateChanged;
    NTabletFlatExecutor::ITransaction* CreateTxShardStateChanged(TEvDataShard::TEvStateChanged::TPtr& ev);

    struct TTxRunConditionalErase;
    NTabletFlatExecutor::ITransaction* CreateTxRunConditionalErase(TEvPrivate::TEvRunConditionalErase::TPtr& ev);

    struct TTxScheduleConditionalErase;
    NTabletFlatExecutor::ITransaction* CreateTxScheduleConditionalErase(TVector<TEvDataShard::TEvConditionalEraseRowsResponse::TPtr>&& responses, const TInstant batchStartTime);

    struct TTxSyncTenant;
    NTabletFlatExecutor::ITransaction* CreateTxSyncTenant(TPathId tabletId);
    struct TTxUpdateTenant;
    NTabletFlatExecutor::ITransaction* CreateTxUpdateTenant(TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr& ev);

    struct TTxPublishToSchemeBoard;
    NTabletFlatExecutor::ITransaction* CreateTxPublishToSchemeBoard(THashMap<TTxId, TDeque<TPathId>>&& paths);
    struct TTxAckPublishToSchemeBoard;
    NTabletFlatExecutor::ITransaction* CreateTxAckPublishToSchemeBoard(NSchemeBoard::NSchemeshardEvents::TEvUpdateAck::TPtr& ev);

    struct TTxOperationPropose;
    NTabletFlatExecutor::ITransaction* CreateTxOperationPropose(TEvSchemeShard::TEvModifySchemeTransaction::TPtr& ev);

    struct TTxOperationProposeCancelTx;
    NTabletFlatExecutor::ITransaction* CreateTxOperationPropose(TEvSchemeShard::TEvCancelTx::TPtr& ev);

    struct TTxOperationProgress;
    NTabletFlatExecutor::ITransaction* CreateTxOperationProgress(TOperationId opId);

    struct TTxOperationPlanStep;
    NTabletFlatExecutor::ITransaction* CreateTxOperationPlanStep(TEvTxProcessing::TEvPlanStep::TPtr& ev);

    struct TTxUpgradeAccessDatabaseRights;
    NTabletFlatExecutor::ITransaction* CreateTxUpgradeAccessDatabaseRights(const TActorId& answerTo, bool isDryRun, std::function< NActors::IEventBase* (const TMap<TPathId, TSet<TString>>&) >);

    struct TTxMakeAccessDatabaseNoInheritable;
    NTabletFlatExecutor::ITransaction* CreateTxMakeAccessDatabaseNoInheritable(const TActorId& answerTo, bool isDryRun, std::function< NActors::IEventBase* (const TMap<TPathId, TSet<TString>>&) >);

    // Per-table conversion table partitions storage format (include partition stats).
    // Atomic: eligibility check + DB row moves across localdb tables + live table flag flip in one go.
    enum class EFormatSwitchStatus {
        Ok,
        AlreadyDone,
        Busy,
        NotATable,
    };
    EFormatSwitchStatus SwitchTablePartitionsFormat(NIceDb::TNiceDb& db, TPathId pathId, bool shardIdxFormat);

    struct TTxTablePartitionsFormatSwitch;
    NTabletFlatExecutor::ITransaction* CreateTxTablePartitionsFormatSwitch(NMon::TEvRemoteHttpInfo::TPtr ev, TPathId pathId, bool shardIdxFormat);

    struct TTxTablePartitionsFormatSweepStep;
    NTabletFlatExecutor::ITransaction* CreateTxTablePartitionsFormatSweepStep();

    struct TTxTablePartitionsFormatSweepAutoStart;
    NTabletFlatExecutor::ITransaction* CreateTxTablePartitionsFormatSweepAutoStart();

    void InitializeTablePartitionsFormatSweep();
    void ContinueTablePartitionsFormatSweep();
    void StartTablePartitionsFormatSweep(NIceDb::TNiceDb& db, bool targetIsShardIdx);
    void PauseTablePartitionsFormatSweep(NIceDb::TNiceDb& db);
    void ResumeTablePartitionsFormatSweep(NIceDb::TNiceDb& db);
    void CancelTablePartitionsFormatSweep(NIceDb::TNiceDb& db);
    void ClearTablePartitionsFormatSweep(NIceDb::TNiceDb& db);

    struct TTxServerlessStorageBilling;
    NTabletFlatExecutor::ITransaction* CreateTxServerlessStorageBilling();

    struct TTxLogin;
    NTabletFlatExecutor::ITransaction* CreateTxLogin(TEvSchemeShard::TEvLogin::TPtr &ev);
    struct TTxListUsers;
    NTabletFlatExecutor::ITransaction* CreateTxListUsers(TEvSchemeShard::TEvListUsers::TPtr &ev);

    template <EventBasePtr TEvPtr>
    NTabletFlatExecutor::ITransaction* CreateTxOperationReply(TOperationId id, TEvPtr& ev);

    struct TTxShredManagerInit;
    NTabletFlatExecutor::ITransaction* CreateTxShredManagerInit();

    struct TTxRunShred;
    NTabletFlatExecutor::ITransaction* CreateTxRunShred();

    struct TTxAddNewShardToShred;
    NTabletFlatExecutor::ITransaction* CreateTxAddNewShardToShred(TEvPrivate::TEvAddNewShardToShred::TPtr& ev);

    struct TTxCancelShredShards;
    NTabletFlatExecutor::ITransaction* CreateTxCancelShredShards(const std::vector<TShardIdx>& oldShards);

    struct TTxRunTenantShred;
    NTabletFlatExecutor::ITransaction* CreateTxRunTenantShred(TEvSchemeShard::TEvTenantShredRequest::TPtr& ev);

    template <typename TEvType>
    struct TTxCompleteShredShard;

    template <typename TEvType>
    NTabletFlatExecutor::ITransaction* CreateTxCompleteShredShard(TEvType& ev);

    struct TTxCompleteShredTenant;
    NTabletFlatExecutor::ITransaction* CreateTxCompleteShredTenant(TEvSchemeShard::TEvTenantShredResponse::TPtr& ev);

    struct TTxCompleteShredBSC;
    NTabletFlatExecutor::ITransaction* CreateTxCompleteShredBSC(TEvBlobStorage::TEvControllerShredResponse::TPtr& ev);

    void PublishToSchemeBoard(THashMap<TTxId, TDeque<TPathId>>&& paths, const TActorContext& ctx);
    void PublishToSchemeBoard(TTxId txId, TDeque<TPathId>&& paths, const TActorContext& ctx);

    void FillTableDescriptionForShardIdx(
        TPathId tableId, TShardIdx shardIdx, NKikimrSchemeOp::TTableDescription* tableDescr,
        TString rangeBegin, TString rangeEnd,
        bool rangeBeginInclusive, bool rangeEndInclusive,
        bool newTable = false);
    // Pre-resolves the rich child descriptions (indexes/cdc streams/sequences)
    // into a template for FillTableDescriptionForShardIdx.
    void FillChildrenDescriptionTemplate(
        TPathId tableId, const TPathElement::TPtr& pinfo, bool newTable,
        NKikimrSchemeOp::TTableDescription* children
    );
    void FillTableDescription(TPathId tableId, ui32 partitionIdx, ui64 schemaVersion, NKikimrSchemeOp::TTableDescription* tableDescr);
    static bool FillUniformPartitioning(TVector<TString>& rangeEnds, ui32 keySize, NScheme::TTypeInfo firstKeyColType,
                                        ui32 partitionCount, const NScheme::TTypeRegistry* typeRegistry, TString& errStr);
    static bool FillSplitPartitioning(TVector<TString>& rangeEnds, const TConstArrayRef<NScheme::TTypeInfo>& keyColTypes,
                                      const ::google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TSplitBoundary>& boundaries,
                                      TString& errStr);

    TString FillAlterTableTxBody(TPathId tableId, TShardIdx shardIdx, TMessageSeqNo seqNo) const;
    TString FillBackupTxBody(TPathId pathId, const NKikimrSchemeOp::TBackupTask& task, ui32 shardNum, TMessageSeqNo seqNo) const;

    static void FillSeqNo(NKikimrTxDataShard::TFlatSchemeTransaction &tx, TMessageSeqNo seqNo);
    static void FillSeqNo(NKikimrTxColumnShard::TSchemaTxBody &tx, TMessageSeqNo seqNo);

    bool IsAsyncIndexImplTable(const TPathId& tableId);
    void FillAsyncIndexInfo(const TPathId& tableId, NKikimrTxDataShard::TFlatSchemeTransaction& tx);

    void DescribeTable(const TTableInfo& tableInfo, const NScheme::TTypeRegistry* typeRegistry,
                       bool fillConfig, NKikimrSchemeOp::TTableDescription* entry) const;
    void DescribeTableIndex(const TPathId& pathId, const TString& name,
        bool fillConfig, bool fillBoundaries, NKikimrSchemeOp::TIndexDescription& entry
    ) const;
    void DescribeTableIndex(const TPathId& pathId, const TString& name, TTableIndexInfo::TPtr indexInfo,
        bool fillConfig, bool fillBoundaries, NKikimrSchemeOp::TIndexDescription& entry
    ) const;
    void DescribeCdcStream(const TPathId& pathId, const TString& name, NKikimrSchemeOp::TCdcStreamDescription& desc);
    void DescribeCdcStream(const TPathId& pathId, const TString& name, TCdcStreamInfo::TPtr info, NKikimrSchemeOp::TCdcStreamDescription& desc);
    void DescribeSequence(const TPathId& pathId, const TString& name,
        NKikimrSchemeOp::TSequenceDescription& desc, bool fillSetVal = false);
    void DescribeSequence(const TPathId& pathId, const TString& name, TSequenceInfo::TPtr info,
        NKikimrSchemeOp::TSequenceDescription& desc, bool fillSetVal = false);
    void DescribeReplication(const TPathId& pathId, const TString& name, NKikimrSchemeOp::TReplicationDescription& desc);
    void DescribeReplication(const TPathId& pathId, const TString& name, TReplicationInfo::TPtr info, NKikimrSchemeOp::TReplicationDescription& desc);
    void DescribeBlobDepot(const TPathId& pathId, const TString& name, NKikimrSchemeOp::TBlobDepotDescription& desc);

    void Handle(NKikimr::NOlap::NBackground::TEvExecuteGeneralLocalTransaction::TPtr& ev, const TActorContext& ctx);
    void Handle(NKikimr::NOlap::NBackground::TEvRemoveSession::TPtr& ev, const TActorContext& ctx);


    void Handle(TEvSchemeShard::TEvInitRootShard::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvSchemeShard::TEvInitTenantSchemeShard::TPtr &ev, const TActorContext &ctx);

    void Handle(TEvSchemeShard::TEvModifySchemeTransaction::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvSchemeShard::TEvDescribeScheme::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvSchemeShard::TEvNotifyTxCompletion::TPtr &ev, const TActorContext &ctx);

    void Handle(TEvSchemeShard::TEvCancelTx::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvPrivate::TEvProgressOperation::TPtr &ev, const TActorContext &ctx);

    // Incremental Restore event handlers
    void Handle(TEvPrivate::TEvRunIncrementalRestore::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvProgressIncrementalRestore::TPtr& ev, const TActorContext& ctx);
    // Data-work completion from DS; SS deduplicates by Generation and records the shard result.
    void Handle(TEvDataShard::TEvIncrementalRestoreShardProgress::TPtr& ev, const TActorContext& ctx);

    // Atomically persists a terminal state row (Completed/Failed) with FinalStatus/FinalIssues.
    // All callers moving to a terminal value must use this to survive reboot visibility.
    static void PersistIncrementalRestoreTerminalState(
        TSchemeShard* self,
        NIceDb::TNiceDb& db,
        ui64 originalOpId,
        TIncrementalRestoreState& state,
        TIncrementalRestoreState::EState terminal,
        ui32 finalStatus,
        const TString& finalIssues = {});

    void EnqueueIncrementalRestoreOperations(
        const TPathId& backupCollectionPathId,
        ui64 operationId,
        const TString& backupName,
        const TActorContext& ctx);

    void DispatchPendingIncrementalRestoreTables(
        TIncrementalRestoreState& state,
        ui64 operationId,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx);

    void EnqueueIncrementalRestoreItem(
        ui64 originalOpId,
        TIncrementalRestoreState& state,
        TIncrementalRestoreState::TItem::EKind kind,
        TPathId tablePathId,
        THolder<TEvSchemeShard::TEvModifySchemeTransaction> request,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx,
        TPathId srcTablePathId = TPathId{});

    // Drops all IncrementalRestoreItem rows for originalOpId and clears the
    // matching in-memory bookkeeping when `state` is non-null.
    void CleanupIncrementalRestoreItems(
        ui64 originalOpId,
        NIceDb::TNiceDb& db,
        TIncrementalRestoreState* state);

    void EnqueueAndDiscoverIndexRestoreOperations(
        const TPathId& backupCollectionPathId,
        ui64 operationId,
        const TString& backupName,
        const TPath& bcPath,
        const TBackupCollectionInfo::TPtr& backupCollectionInfo,
        const TActorContext& ctx);

    void EnqueueIncrementalRestoreIndexesRecursive(
        ui64 operationId,
        const TString& backupName,
        const TBackupCollectionInfo::TPtr& backupCollectionInfo,
        const TPath& currentPath,
        const TString& accumulatedRelativePath,
        const TActorContext& ctx);

    // Registers the sub-op in orchestrator maps and seeds ExpectedShards from the table's shards.
    void TrackIncrementalRestoreSubOpAndExpectedShards(
        TOperationId subOpId,
        TPathId tablePathId,
        ui64 incrementalRestoreId,
        TIncrementalRestoreState& state);

    // Sends TEvIncrementalRestoreSrcCreateRequest to every src-table shard;
    // tracks payloads for pipe-retry and reboot re-dispatch.
    void DispatchIncrementalRestoreShardRequests(
        TOperationId subOpId,
        TPathId srcPathId,
        TPathId dstPathId,
        ui64 incrementalRestoreId,
        TIncrementalRestoreState& state,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx);

    void SendIncrementalRestoreShardRequest(
        TIncrementalRestoreOpId restoreOpId,
        TOperationId subOpId,
        TShardIdx shardIdx,
        TTabletId tabletId,
        TPathId srcPathId,
        TPathId dstPathId,
        const TActorContext& ctx);

    void PersistIncrementalRestoreShardDispatch(
        const TIncrementalRestoreState& state,
        ui64 incrementalRestoreId,
        TOperationId subOpId,
        NIceDb::TNiceDb& db);

    void ReDispatchPathAIncrementalRestoreOnInit(
        ui64 incrementalRestoreId,
        TIncrementalRestoreState& state,
        const TActorContext& ctx);

    void CreateSingleTableRestoreOperation(
        const TPathId& backupCollectionPathId,
        ui64 operationId,
        const TString& backupName,
        const TString& targetTablePath,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx);

    void CreateSingleIndexRestoreOperation(
        ui64 operationId,
        const TString& backupName,
        const TPath& bcPath,
        const TString& relativeTablePath,
        const TString& indexName,
        const TString& targetTablePath,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx,
        const TString& specificImplTableName = "");

    TString FindIncrementalRestoreTargetTablePath(
        const TBackupCollectionInfo::TPtr& backupCollectionInfo,
        const TString& relativeTablePath);

    void Handle(TEvDataShard::TEvProposeTransactionAttachResult::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvTabletPipe::TEvServerConnected::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvTabletPipe::TEvServerDisconnected::TPtr &ev, const TActorContext &ctx);

    void Handle(TEvHive::TEvCreateTabletReply::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvHive::TEvAdoptTabletReply::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvHive::TEvDeleteTabletReply::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvPrivate::TEvSubscribeToShardDeletion::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvHive::TEvDeleteOwnerTabletsReply::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvHive::TEvUpdateTabletsObjectReply::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvHive::TEvUpdateDomainReply::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvPersQueue::TEvDropTabletReply::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvColumnShard::TEvProposeTransactionResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvColumnShard::TEvNotifyTxCompletionResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NSequenceShard::TEvSequenceShard::TEvCreateSequenceResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NSequenceShard::TEvSequenceShard::TEvDropSequenceResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NSequenceShard::TEvSequenceShard::TEvUpdateSequenceResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NSequenceShard::TEvSequenceShard::TEvFreezeSequenceResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NSequenceShard::TEvSequenceShard::TEvRestoreSequenceResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NSequenceShard::TEvSequenceShard::TEvRedirectSequenceResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NSequenceShard::TEvSequenceShard::TEvGetSequenceResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NReplication::TEvController::TEvCreateReplicationResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NReplication::TEvController::TEvAlterReplicationResult::TPtr &ev, const TActorContext &ctx);
    void Handle(NReplication::TEvController::TEvDropReplicationResult::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvDataShard::TEvProposeTransactionResult::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvDataShard::TEvSchemaChanged::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvStateChanged::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvPersQueue::TEvUpdateConfigResponse::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSubDomain::TEvConfigureStatus::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvBlockStore::TEvUpdateVolumeConfigResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvFileStore::TEvUpdateConfigResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(NKesus::TEvKesus::TEvSetConfigResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvInitTenantSchemeShardResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvPublishTenantAsReadOnly::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvPublishTenantAsReadOnlyResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvPublishTenant::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvPublishTenantResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvMigrateSchemeShard::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvMigrateSchemeShardResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvMigrateSchemeShardResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvCompactTableResult::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvDataShard::TEvCompactBorrowedResult::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvSchemeShard::TEvWakeupToRunShred::TPtr &ev, const TActorContext &ctx);
    void Handle(TEvSchemeShard::TEvTenantShredRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvVacuumResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvKeyValue::TEvVacuumResponse__HandlePtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvTenantShredResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvAddNewShardToShred::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBlobStorage::TEvControllerShredResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBlobDepot::TEvApplyConfigResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvShredInfoRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvShredManualStartupRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvWakeupToRunShredBSC::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvSchemeShard::TEvProcessingRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvSyncTenantSchemeShard::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvUpdateTenantSchemeShard::TPtr& ev, const TActorContext& ctx);

    void Handle(NSchemeBoard::NSchemeshardEvents::TEvUpdateAck::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvTxProcessing::TEvPlanStep::TPtr &ev, const TActorContext &ctx);

    void Handle(TEvents::TEvUndelivered::TPtr& ev, const TActorContext& ctx);
    void Handle(NMon::TEvRemoteHttpInfo::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvDataShard::TEvInitSplitMergeDestinationAck::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvSplitAck::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvSplitPartitioningChangedAck::TPtr& ev, const TActorContext& ctx);

    void ExecuteTableStatsBatch(const TActorContext& ctx);
    void ScheduleTableStatsBatch(const TActorContext& ctx);
    void Handle(TEvPrivate::TEvPersistTableStats::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRevisitSplitMerge::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvPeriodicTableStats::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvPeriodicTableStatsParsed::TPtr& ev, const TActorContext& ctx);
    void HandlePeriodicTableStats(TEvDataShard::TEvPeriodicTableStats::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvGetTableStatsResult::TPtr& ev, const TActorContext& ctx);

    void ExecuteTopicStatsBatch(const TActorContext& ctx);
    void ScheduleTopicStatsBatch(const TActorContext& ctx);
    void Handle(TEvPrivate::TEvPersistTopicStats::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPersQueue::TEvPeriodicTopicStats::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvSchemeShard::TEvFindTabletSubDomainPathId::TPtr& ev, const TActorContext& ctx);

    bool ProcessPendingConditionalEraseResponseBatch(const TInstant& now, const TActorContext& ctx);
    void ScheduleConditionalEraseRun(const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRunConditionalErase::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvFlushConditionalEraseBatch::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvDataShard::TEvConditionalEraseRowsResponse::TPtr& ev, const TActorContext& ctx);
    void ConditionalEraseHandleDisconnect(TTabletId tabletId, const TActorId& clientId, const TActorContext& ctx);

    void Handle(NSysView::TEvSysView::TEvGetPartitionStats::TPtr& ev, const TActorContext& ctx);

    void ScheduleServerlessStorageBilling(const TActorContext& ctx);
    void Handle(TEvPrivate::TEvServerlessStorageBilling::TPtr& ev, const TActorContext& ctx);

    void Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr &ev, const TActorContext &ctx);
    void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr &ev, const TActorContext &ctx);

    void Handle(TEvSchemeShard::TEvLogin::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvListUsers::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvPrivate::TEvProgressTablePartitionsFormatSweep::TPtr& ev, const TActorContext& ctx);

    void Handle(NKikimr::NTestShard::TEvControlResponse__HandlePtr& ev, const TActorContext& ctx);

    void RestartPipeTx(TTabletId tabletId, const TActorContext& ctx);

    TOperationId RouteIncoming(TTabletId tabletId, const TActorContext& ctx);

    // namespace NLongRunningCommon {
    struct TXxport {
        class TTxBase;
        template <typename TInfo, typename TEvRequest, typename TEvResponse> struct TTxGet;
        template <typename TInfo, typename TEvRequest, typename TEvResponse, typename TDerived> struct TTxList;
    };

    void Handle(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvCreateResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvNotifyTxCompletionRegistered::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSchemeShard::TEvCancelTxResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvCancelResponse::TPtr& ev, const TActorContext& ctx);
    // } // NLongRunningCommon

    // namespace NExport {
    THashMap<ui64, TExportInfo::TPtr> Exports;
    THashMap<TString, TExportInfo::TPtr> ExportsByUid;
    TSet<std::pair<TInstant, ui64>> ExportsByTime;
    THashMap<TTxId, std::pair<ui64, ui32>> TxIdToExport;
    THashMap<TTxId, THashSet<ui64>> TxIdToDependentExport;
    THashMap<TTxId, THashSet<TIndexBuildId>> TxIdToDependentIndexBuild;
    // This set is needed to kill all the running scheme uploaders on SchemeShard death.
    THashSet<TActorId> RunningExportSchemeUploaders;

    // Incremental restore transaction tracking
    THashMap<TTxId, ui64> TxIdToIncrementalRestore;

    void FromXxportInfo(NKikimrExport::TExport& exprt, const TExportInfo& exportInfo);
    void AddExport(const TExportInfo::TPtr& exportInfo);

    static void PersistCreateExport(NIceDb::TNiceDb& db, const TExportInfo& exportInfo);
    void PersistRemoveExport(NIceDb::TNiceDb& db, const TExportInfo& exportInfo);
    static void PersistExportPathId(NIceDb::TNiceDb& db, const TExportInfo& exportInfo);
    static void PersistExportState(NIceDb::TNiceDb& db, const TExportInfo& exportInfo);
    static void PersistExportMetadata(NIceDb::TNiceDb& db, const TExportInfo& exportInfo);
    static void PersistExportItemState(NIceDb::TNiceDb& db, const TExportInfo& exportInfo, ui32 targetIdx);
    static void EraseEncryptionKey(NIceDb::TNiceDb& db, TExportInfo& exportInfo); // Erases encryption key (if any) for the export after moving to the final state and persists it in the database

    struct TExport {
        struct TTxCreate;
        struct TTxGet;
        struct TTxCancel;
        struct TTxCancelAck;
        struct TTxForget;
        struct TTxList;

        struct TTxProgress;
    };

    NTabletFlatExecutor::ITransaction* CreateTxCreateExport(TEvExport::TEvCreateExportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxGetExport(TEvExport::TEvGetExportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancelExport(TEvExport::TEvCancelExportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancelExportAck(TEvSchemeShard::TEvCancelTxResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForgetExport(TEvExport::TEvForgetExportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxListExports(TEvExport::TEvListExportsRequest::TPtr& ev);

    NTabletFlatExecutor::ITransaction* CreateTxProgressExport(ui64 id);
    NTabletFlatExecutor::ITransaction* CreateTxProgressExport(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressExport(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressExport(TTxId completedTxId);
    NTabletFlatExecutor::ITransaction* CreateTxProgressExport(TEvPrivate::TEvExportSchemeUploadResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressExport(TEvPrivate::TEvExportUploadMetadataResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressExport(TEvPrivate::TEvExportCompletionUploadResult::TPtr& ev);

    void Handle(TEvExport::TEvCreateExportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvExport::TEvGetExportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvExport::TEvCancelExportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvExport::TEvForgetExportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvExport::TEvListExportsRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TAutoPtr<TEventHandle<NSchemeShard::NBackground::TEvListRequest>>& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvExportSchemeUploadResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvExportUploadMetadataResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvExportCompletionUploadResult::TPtr& ev, const TActorContext& ctx);

    void ResumeExports(const TVector<ui64>& exportIds, const TActorContext& ctx);
    // } // NExport

    // namespace NImport {
    THashMap<ui64, TImportInfo::TPtr> Imports;
    THashMap<TString, TImportInfo::TPtr> ImportsByUid;
    TSet<std::pair<TInstant, ui64>> ImportsByTime;
    THashMap<TTxId, std::pair<ui64, ui32>> TxIdToImport;
    THashSet<TActorId> RunningImportSchemeGetters;
    THashSet<TActorId> RunningImportSchemeQueryExecutors;
    THashSet<TActorId> RunningImportKesusRestorers;

    void FromXxportInfo(NKikimrImport::TImport& exprt, const TImportInfo& importInfo);
    void AddImport(const TImportInfo::TPtr& importInfo);

    static void PersistCreateImport(NIceDb::TNiceDb& db, const TImportInfo& importInfo);
    static void PersistNewImportItem(NIceDb::TNiceDb& db, const TImportInfo& importInfo, ui32 itemIdx);
    static void PersistSchemaMappingImportFields(NIceDb::TNiceDb& db, const TImportInfo& importInfo, const TVector<TImportInfo::TItem>& resolvedItems);
    void PersistRemoveImport(NIceDb::TNiceDb& db, const TImportInfo& importInfo);
    static void PersistImportState(NIceDb::TNiceDb& db, const TImportInfo& importInfo);
    static void PersistImportSettings(NIceDb::TNiceDb& db, const TImportInfo& importInfo);
    static void PersistImportItemState(NIceDb::TNiceDb& db, const TImportInfo& importInfo, ui32 itemIdx);
    static void PersistImportItemScheme(NIceDb::TNiceDb& db, const TImportInfo& importInfo, ui32 itemIdx);
    static void PersistImportItemPreparedCreationQuery(NIceDb::TNiceDb& db, const TImportInfo& importInfo, ui32 itemIdx);
    static void PersistImportItemDstPathId(NIceDb::TNiceDb& db, const TImportInfo& importInfo, ui32 itemIdx);
    static void EraseEncryptionKey(NIceDb::TNiceDb& db, TImportInfo& importInfo); // Erases encryption key (if any) for the import after moving to the final state and persists it in the database

    struct TImport {
        struct TTxCreate;
        struct TTxGet;
        struct TTxCancel;
        struct TTxCancelAck;
        struct TTxForget;
        struct TTxList;

        struct TTxProgress;
    };

    NTabletFlatExecutor::ITransaction* CreateTxCreateImport(TEvImport::TEvCreateImportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxGetImport(TEvImport::TEvGetImportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancelImport(TEvImport::TEvCancelImportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancelImportAck(TEvSchemeShard::TEvCancelTxResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancelImportAck(TEvIndexBuilder::TEvCancelResponse::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForgetImport(TEvImport::TEvForgetImportRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxListImports(TEvImport::TEvListImportsRequest::TPtr& ev);

    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(ui64 id, const TMaybe<ui32>& itemIdx = Nothing());
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TEvPrivate::TEvImportSchemeReady::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TEvPrivate::TEvImportSchemaMappingReady::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TEvPrivate::TEvImportSchemeQueryResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TEvPrivate::TEvImportKesusResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TEvIndexBuilder::TEvCreateResponse::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressImport(TTxId completedTxId);

    void Handle(TEvImport::TEvCreateImportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvImport::TEvGetImportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvImport::TEvCancelImportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvImport::TEvForgetImportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvImport::TEvListImportsRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvImport::TEvListObjectsInS3ExportRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvImportSchemeReady::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvImportSchemaMappingReady::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvImportSchemeQueryResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvImportKesusResult::TPtr& ev, const TActorContext& ctx);

    void ResumeImports(const TVector<ui64>& ids, const TActorContext& ctx);
    // } // NImport

    // namespace NBackup {
    void Handle(TEvBackup::TEvFetchBackupCollectionsRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvListBackupCollectionsRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvCreateBackupCollectionRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvReadBackupCollectionRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvUpdateBackupCollectionRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvDeleteBackupCollectionRequest::TPtr& ev, const TActorContext& ctx);

    TMap<ui64, TIncrementalBackupInfo::TPtr> IncrementalBackups;

    void PersistIncrementalBackup(NIceDb::TNiceDb& db, ui64 id);
    static void PersistIncrementalBackup(NIceDb::TNiceDb& db, const TIncrementalBackupInfo& info);
    static void PersistRemoveIncrementalBackup(NIceDb::TNiceDb& db, const TIncrementalBackupInfo& info);
    static void PersistIncrementalBackupState(NIceDb::TNiceDb& db, const TIncrementalBackupInfo& info);
    static void PersistIncrementalBackupItem(NIceDb::TNiceDb& db, ui64 backupId, const TIncrementalBackupInfo::TItem& item);

    struct TIncrementalBackup {
        struct TTxGet;
        struct TTxForget;
        struct TTxList;

        struct TTxProgress;
    };

    struct TIncrementalRestore {
        struct TTxGet;
        struct TTxForget;
        struct TTxList;
    };

    NTabletFlatExecutor::ITransaction* CreateTxGet(TEvBackup::TEvGetIncrementalBackupRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForget(TEvBackup::TEvForgetIncrementalBackupRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxList(TEvBackup::TEvListIncrementalBackupsRequest::TPtr& ev);

    NTabletFlatExecutor::ITransaction* CreateTxGetRestore(TEvBackup::TEvGetBackupCollectionRestoreRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForgetRestore(TEvBackup::TEvForgetBackupCollectionRestoreRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxListRestore(TEvBackup::TEvListBackupCollectionRestoresRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgress(ui64 id);
    NTabletFlatExecutor::ITransaction* CreateTxProgress(TEvPrivate::TEvContinuousBackupCleanerResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgress(TEvPersQueue::TEvOffloadStatus::TPtr& ev);

    void Handle(TEvBackup::TEvGetIncrementalBackupRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvForgetIncrementalBackupRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvListIncrementalBackupsRequest::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvBackup::TEvGetBackupCollectionRestoreRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvForgetBackupCollectionRestoreRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvListBackupCollectionRestoresRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPersQueue::TEvOffloadStatus::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvContinuousBackupCleanerResult::TPtr& ev, const TActorContext& ctx);

    void ResumeIncrementalBackups(const TVector<ui64>& incrementalBackupsIds, const TActorContext& ctx);

    // Trackable full-backup control ops keyed by op id.
    // Persisted in Schema::FullBackups (Table<136>) + Schema::FullBackupItems (Table<137>).
    // Items are keyed by destination TPathId because CCT children are not 1-1 with user-visible items.
    TMap<ui64, TFullBackupInfo::TPtr> FullBackups;

    // Reverse index: backup-collection TPathId -> running control op id.
    // Rebuilt at TTxInit from non-terminal rows; used by the control op's Propose
    // to reject concurrent BACKUPs on the same collection without a new EPathState marker.
    THashMap<TPathId, ui64> BCPathToFullBackup;

    void PersistFullBackup(NIceDb::TNiceDb& db, ui64 id);
    static void PersistFullBackup(NIceDb::TNiceDb& db, const TFullBackupInfo& info);
    static void PersistRemoveFullBackup(NIceDb::TNiceDb& db, const TFullBackupInfo& info);
    static void PersistFullBackupState(NIceDb::TNiceDb& db, const TFullBackupInfo& info);
    static void PersistFullBackupItem(NIceDb::TNiceDb& db, ui64 backupId, const TFullBackupInfo::TItem& item);

    // Fills the TFullBackup proto from in-memory info (shared by GET and LIST).
    // Progress uses ExpectedItemCount, not Items.size(): items register lazily.
    static void FillFullBackupProto(NKikimrBackup::TFullBackup& out, const TFullBackupInfo& info);

    // Persists terminal state atomically with op completion (durable source of truth).
    void FinalizeFullBackupOnOpComplete(NIceDb::TNiceDb& db, ui64 id, const TActorContext& ctx);

    void ResumeFullBackups(const TVector<ui64>& ids, const TActorContext& ctx);

    struct TFullBackup {
        struct TTxProgress;
        struct TTxGet;
        struct TTxList;
        struct TTxForget;
    };

    NTabletFlatExecutor::ITransaction* CreateTxFullBackupProgress(ui64 id);
    NTabletFlatExecutor::ITransaction* CreateTxFullBackupProgress(TEvPrivate::TEvFullBackupItemDone::TPtr& ev);

    NTabletFlatExecutor::ITransaction* CreateTxGetFullBackup(TEvBackup::TEvGetFullBackupRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxListFullBackups(TEvBackup::TEvListFullBackupsRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForgetFullBackup(TEvBackup::TEvForgetFullBackupRequest::TPtr& ev);

    void Handle(TEvPrivate::TEvFullBackupItemDone::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvGetFullBackupRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvListFullBackupsRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvBackup::TEvForgetFullBackupRequest::TPtr& ev, const TActorContext& ctx);
    // } // NBackup

    void FillTableSchemaVersion(ui64 schemaVersion, NKikimrSchemeOp::TTableDescription *tableDescr) const;

    // namespace NIndexBuilder {
    TControlWrapper AllowDataColumnForIndexTable;

    THashMap<TIndexBuildId, std::shared_ptr<TIndexBuildInfo>> IndexBuilds;
    THashMap<TString, std::shared_ptr<TIndexBuildInfo>> IndexBuildsByUid;
    TSet<std::pair<TInstant, TIndexBuildId>> IndexBuildsByTime;
    THashMap<TTxId, TIndexBuildId> TxIdToIndexBuilds;
    THashMap<TActorId, TIndexBuildId> HnswProbeAliases;
    void ClearHnswProbeAlias(TIndexBuildInfo& buildInfo);

    // do not share pipes with operations
    // also do not share pipes between IndexBuilds
    TDedicatedPipePool<TIndexBuildId> IndexBuildPipes;

    TDedicatedPipePool<TIndexBuildId> SetColumnConstraintPipes;

    void AddIndexBuild(const std::shared_ptr<TIndexBuildInfo>& indexInfo);

    void PersistCreateBuildIndex(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);

    NKikimrIndexBuilder::TIndexBuildScanSettings ResolveIndexBuildScanSettings(
        const NKikimrIndexBuilder::TIndexBuildScanSettings& requested, bool isColumnBuild) const;
    void PersistBuildIndexSpecializedDescription(NIceDb::TNiceDb& db, const TIndexBuildInfo& info);
    void PersistBuildIndexState(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexAddIssue(NIceDb::TNiceDb& db, TIndexBuildInfo& indexInfo, const TString& issue);
    void PersistBuildIndexCancelRequest(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);

    // Persists the fulltext rowid auto-provisioning intent + child-build linkage fields together.
    void PersistBuildIndexFulltextProvisioning(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);

    void PersistBuildIndexAlterMainTableTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexCreateBuildSequenceTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexInitiateTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexLockTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexApplyTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexUnlockTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexDropColumnsTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);

    void PersistBuildIndexShardStatusInitiate(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus);
    void PersistBuildIndexShardStatus(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus);
    void PersistBuildIndexShardRange(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus);
    void PersistBuildIndexShardStatusFulltext(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus);
    void PersistBuildIndexShardStatusReset(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, TIndexBuildShardStatus& shardStatus);
    void PersistBuildIndexShardStatusReset(NIceDb::TNiceDb& db, TIndexBuildInfo& info);

    void PersistBuildIndexProcessed(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexBilled(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);

    void PersistBuildIndexKMeansState(NIceDb::TNiceDb& db, const TIndexBuildInfo& buildInfo);
    void PersistBuildIndexSampleForget(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    bool PersistBuildIndexSampleForgetAll(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexSampleToClusters(NIceDb::TNiceDb& db, TIndexBuildInfo& indexInfo);
    void PersistBuildIndexClustersToSample(NIceDb::TNiceDb& db, TIndexBuildInfo& indexInfo);
    void PersistBuildIndexClusterSize(NIceDb::TNiceDb& db, const TIndexBuildInfo& info, ui32 i);
    void PersistBuildIndexClustersUpdate(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    void PersistBuildIndexClustersForget(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);
    bool PersistBuildIndexForget(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo);

    struct TIndexBuilder {
        class TTxBase;

        template<typename TRequest, typename TResponse>
        class TTxSimple;

        class TTxCreate;
        struct TTxGet;
        struct TTxCancel;
        struct TTxForget;
        struct TTxList;

        struct TTxProgress;
        struct TTxReply;
        struct TTxReplyAllocate;
        struct TTxReplyModify;
        struct TTxReplyCompleted;
        struct TTxReplyProgress;
        struct TTxReplyRetry;
        struct TTxReplySampleK;
        struct TTxReplyReshuffleKMeans;
        struct TTxReplyRecomputeKMeans;
        struct TTxReplyFilterKMeans;
        struct TTxReplyLocalKMeans;
        struct TTxReplyDeltaKMeans;
        struct TTxReplyPrefixKMeans;
        struct TTxReplyUploadSample;
        struct TTxReplyValidateUniqueIndex;
        struct TTxReplyFulltextIndex;
        struct TTxReplyFulltextDict;
        struct TTxReplyStatistics;

        struct TTxPipeReset;
        struct TTxBilling;

        class TTxCreateSetColumnConstraint;
        struct TTxProgressSetColumnConstraint;
        struct TTxGetSetColumnConstraint;
        struct TTxListSetColumnConstraint;
        struct TTxForgetSetColumnConstraint;
        struct TTxCancelSetColumnConstraint;
    };

    NTabletFlatExecutor::ITransaction* CreateTxCreate(TEvIndexBuilder::TEvCreateRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxGet(TEvIndexBuilder::TEvGetRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancel(TEvIndexBuilder::TEvCancelRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForget(TEvIndexBuilder::TEvForgetRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxList(TEvIndexBuilder::TEvListRequest::TPtr& ev);
    void Handle(TEvPrivate::TEvProgressHnswIndexBuild::TPtr& ev, const TActorContext& ctx);
    NTabletFlatExecutor::ITransaction* CreateTxProgress(TIndexBuildId id);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvTxAllocatorClient::TEvAllocateResult::TPtr& allocateResult);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& modifyResult);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TTxId completedTxId);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvBuildIndexProgressResponse::TPtr& progress);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvSampleKResponse::TPtr& sampleK);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvReshuffleKMeansResponse::TPtr& reshuffle);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvRecomputeKMeansResponse::TPtr& recompute);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvFilterKMeansResponse::TPtr& filter);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvLocalKMeansResponse::TPtr& local);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvDeltaKMeansResponse::TPtr& delta);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvPrefixKMeansResponse::TPtr& prefix);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvIndexBuilder::TEvUploadSampleKResponse::TPtr& upload);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvValidateUniqueIndexResponse::TPtr& response);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvBuildFulltextIndexResponse::TPtr& response);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvDataShard::TEvBuildFulltextDictResponse::TPtr& response);
    NTabletFlatExecutor::ITransaction* CreateTxReply(TEvIndexBuilder::TEvGetIndexStatsResponse::TPtr& response);
    NTabletFlatExecutor::ITransaction* CreatePipeRetry(TIndexBuildId indexBuildId, TTabletId tabletId);
    NTabletFlatExecutor::ITransaction* CreateTxBilling(TEvPrivate::TEvIndexBuildingMakeABill::TPtr& ev);

    void Handle(TEvIndexBuilder::TEvCreateRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvGetRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvCheckHnswBuildGate::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvCancelRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvForgetRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvListRequest::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvDataShard::TEvBuildIndexProgressResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvSampleKResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvReshuffleKMeansResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvRecomputeKMeansResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvFilterKMeansResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvLocalKMeansResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvDeltaKMeansResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvPrefixKMeansResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvUploadSampleKResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvValidateUniqueIndexResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvBuildFulltextIndexResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvBuildFulltextDictResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvIndexBuilder::TEvGetIndexStatsResponse::TPtr& ev, const TActorContext& ctx);

    void Handle(TEvPrivate::TEvIndexBuildingMakeABill::TPtr& ev, const TActorContext& ctx);

    void Resume(const TDeque<TIndexBuildId>& indexIds, const TActorContext& ctx);
    void SetupRouting(const TDeque<TIndexBuildId>& indexIds, const TActorContext& ctx);


    // Begin SetColumnConstraint
    void Handle(TEvSetColumnConstraint::TEvCreateRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSetColumnConstraint::TEvGetRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSetColumnConstraint::TEvListRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSetColumnConstraint::TEvForgetRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvSetColumnConstraint::TEvCancelRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvValidateRowConditionResponse::TPtr& ev, const TActorContext& ctx);
    NTabletFlatExecutor::ITransaction* CreateTxCreateSetColumnConstraint(TEvSetColumnConstraint::TEvCreateRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxGetSetColumnConstraint(TEvSetColumnConstraint::TEvGetRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxListSetColumnConstraint(TEvSetColumnConstraint::TEvListRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForgetSetColumnConstraint(TEvSetColumnConstraint::TEvForgetRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancelSetColumnConstraint(TEvSetColumnConstraint::TEvCancelRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxSetColumnConstraintProgress(TIndexBuildId id);
    NTabletFlatExecutor::ITransaction* CreateTxReplyAllocateSetColumnConstraint(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxReplyModifySetColumnConstraint(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxReplyCompletedSetColumnConstraint(TTxId completedTxId);
    NTabletFlatExecutor::ITransaction* CreateTxReplyValidateRowCondition(TIndexBuildId operationId, TEvDataShard::TEvValidateRowConditionResponse::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreatePipeRetrySetColumnConstraint(TIndexBuildId operationId, TTabletId tabletId);

    THashMap<TIndexBuildId, std::shared_ptr<TSetColumnConstraintOperationInfo>> SetColumnConstraintOperations;
    THashMap<TString, std::shared_ptr<TSetColumnConstraintOperationInfo>> SetColumnConstraintOperationsByUid;
    TSet<std::pair<TInstant, TIndexBuildId>> SetColumnConstraintOperationsByTime;
    THashMap<TTxId, TIndexBuildId> TxIdToSetColumnConstraintOperations;
    // txIds of concurrent operations (e.g. a backup CopyTable) that a
    // SetColumnConstraint operation is currently waiting on before it can retry
    // one of its own internal sub-transactions.
    THashMap<TTxId, THashSet<TIndexBuildId>> TxIdToDependentSetColumnConstraint;

    void PersistCreateSetColumnConstraint(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& indexInfo);
    void PersistSetColumnConstraintState(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& indexInfo);
    void PersistSetColumnConstraintResetSubState(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintLockTxId(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintLockTxStatus(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintLockTxDone(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintLockNullWritesTxId(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintLockNullWritesTxStatus(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintLockNullWritesTxDone(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintUnlockNullWritesTxId(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintUnlockNullWritesTxStatus(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintUnlockNullWritesTxDone(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintUnlockTxId(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintUnlockTxStatus(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintUnlockTxDone(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintValidationFailedValue(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintCancellation(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintShardDone(NIceDb::TNiceDb& db, TIndexBuildId operationId, TShardIdx shardIdx, const TSetColumnConstraintOperationInfo& operationInfo);
    void PersistSetColumnConstraintForget(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& info);
    void ForgetSetColumnConstraint(NIceDb::TNiceDb& db, const TSetColumnConstraintOperationInfo& info);

    void AddSetColumnConstraintOperation(const std::shared_ptr<TSetColumnConstraintOperationInfo>& indexInfo);

    // End SetColumnConstraint

    // } // NIndexBuilder

    // namespace NForcedCompaction {
    THashMap<ui64, TForcedCompactionInfo::TPtr> ForcedCompactions;
    TSet<std::pair<TInstant, ui64>> ForcedCompactionsByTime;
    THashMap<TPathId, TForcedCompactionInfo::TPtr> InProgressForcedCompactionsByTable;
    THashMap<TShardIdx, TForcedCompactionInfo::TPtr> InProgressForcedCompactionsByShard;

    TFifoQueue<TPathId> ForcedCompactionTablesQueue;
    THashMap<TPathId, TFifoQueue<TShardIdx>> ForcedCompactionShardsByTable;
    ui64 ForcedCompactionTotalInQueues = 0;
    bool ForcedCompactionProgressScheduled = false;

    THashMap<TShardIdx, TForcedCompactionInfo::TPtr> ForcedCompactionsDoneShardsToPersist; // info may be null
    ui32 ForcedCompactionPersistBatchSize = 100;
    TInstant ForcedCompactionProgressStartTime;
    TDuration ForcedCompactionPersistBatchMaxTime = TDuration::MilliSeconds(100);
    bool ForcedCompactionNeedsImmediatePersist = false;
    ui32 ForcedCompactionStoredOperationsLimit = 1000; // total operations, 0 means unlimited
    bool ForcedCompactionAutoForgetOperations = true;

    struct TCancellingForcedCompaction {
        struct TWaiter {
            TActorId ActorId;
            ui64 TxId;
            ui64 Cookie;
        };

        TForcedCompactionInfo::TPtr Info;
        std::optional<TWaiter> Waiter;

        explicit TCancellingForcedCompaction(TForcedCompactionInfo::TPtr info)
            : Info(std::move(info))
            , Waiter(std::nullopt)
        {}

        TCancellingForcedCompaction(TForcedCompactionInfo::TPtr info, TActorId waiter, ui64 txId, ui64 cookie)
            : Info(std::move(info))
            , Waiter(TWaiter(waiter, txId, cookie))
        {}
    };
    TVector<TCancellingForcedCompaction> CancellingForcedCompactions;

    struct TForcedCompaction {
        struct TTxCreate;
        struct TTxGet;
        struct TTxCancel;
        struct TTxForget;
        struct TTxList;
        struct TTxProgress;
    };

    void AddForcedCompaction(const TForcedCompactionInfo::TPtr& forcedCompactionInfo);
    void AddForcedCompactionShard(const TShardIdx& shardId, const TPathId& tablePathId, const TForcedCompactionInfo::TPtr& forcedCompactionInfo);
    void ForgetForcedCompactionShard(const TShardIdx& shardId, const TForcedCompactionInfo::TPtr& forcedCompactionInfo); // info may be null

    void PersistForcedCompactionState(NIceDb::TNiceDb& db, const TForcedCompactionInfo& forcedCompactionInfo);
    void PersistForcedCompactionForget(NIceDb::TNiceDb& db, const TForcedCompactionInfo& forcedCompactionInfo);
    void ForgetForcedCompaction(NIceDb::TNiceDb& db, const TForcedCompactionInfo& forcedCompactionInfo);
    // Ensures there is room to store one more operation within ForcedCompactionStoredOperationsLimit,
    // auto-forgetting the oldest finished operations when ForcedCompactionAutoForgetOperations is enabled.
    // Returns false if the limit is reached and no room could be made.
    bool TryFreeForcedCompactionSlot(NIceDb::TNiceDb& db, const TActorContext& ctx);
    void PersistForcedCompactionShards(NIceDb::TNiceDb& db, const TForcedCompactionInfo& forcedCompactionInfo, const TVector<std::pair<TShardIdx, TPathId>>& shardsToCompact);
    void PersistForcedCompactionShards(NIceDb::TNiceDb& db, const TForcedCompactionInfo& forcedCompactionInfo, const TVector<TShardIdx>& shardsToCompact);
    void PersistForcedCompactionDoneShard(NIceDb::TNiceDb& db, const TShardIdx& shardId);

    void FromForcedCompactionInfo(NKikimrForcedCompaction::TForcedCompaction& compaction, const TForcedCompactionInfo& forcedCompactionInfo);

    void CompleteForcedCompactionForShard(const TShardIdx& shardIdx, const TActorContext &ctx);
    bool IsForcedCompactionCompleted(const TForcedCompactionInfo& forcedCompactionInfo) const;
    void RetryForcedCompactionForShard(const TShardIdx& shardIdx, const TPathId& tablePathId, const TActorContext &ctx);
    void ProcessForcedCompactionQueues();
    void UpdateForcedCompactionQueueMetrics();

    void EnqueueForcedCompaction(const TShardIdx& shardIdx);
    NOperationQueue::EStartStatus StartForcedCompaction(const TShardIdx& shardIdx);
    void OnForcedCompactionTimeout(const TShardIdx& shardIdx);
    void HandleForcedCompactionResult(TEvDataShard::TEvCompactTableResult::TPtr &ev, const TActorContext &ctx);
    void ScheduleForcedCompactionProgress(const TActorContext& ctx);

    void ProcessForcedCompactionOnSplitMerge(
        NIceDb::TNiceDb& db,
        const TPathId& tablePathId,
        const TVector<TShardIdx>& srcShardIdxs,
        const TVector<TShardIdx>& dstShardIdxs);

    NTabletFlatExecutor::ITransaction* CreateTxCreateForcedCompaction(TEvForcedCompaction::TEvCreateRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxGetForcedCompaction(TEvForcedCompaction::TEvGetRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxCancelForcedCompaction(TEvForcedCompaction::TEvCancelRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxForgetForcedCompaction(TEvForcedCompaction::TEvForgetRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxListForcedCompaction(TEvForcedCompaction::TEvListRequest::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressForcedCompaction();

    void Handle(TEvForcedCompaction::TEvCreateRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvForcedCompaction::TEvGetRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvForcedCompaction::TEvCancelRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvForcedCompaction::TEvForgetRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvForcedCompaction::TEvListRequest::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvProgressForcedCompaction::TPtr& ev, const TActorContext& ctx);
    // } // NForcedCompaction

    // namespace NCdcStreamScan {
    struct TCdcStreamScan {
        struct TTxProgress;
    };

    TDedicatedPipePool<TPathId> CdcStreamScanPipes;

    NTabletFlatExecutor::ITransaction* CreateTxProgressCdcStreamScan(TEvPrivate::TEvRunCdcStreamScan::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressCdcStreamScan(TEvDataShard::TEvCdcStreamScanResponse::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreatePipeRetry(const TPathId& streamPathId, TTabletId tabletId);

    void Handle(TEvPrivate::TEvRunCdcStreamScan::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDataShard::TEvCdcStreamScanResponse::TPtr& ev, const TActorContext& ctx);

    // Incremental Restore Scan
    void ProgressIncrementalRestore(ui64 operationId);
    NTabletFlatExecutor::ITransaction* CreateTxProgressIncrementalRestore(TEvPrivate::TEvRunIncrementalRestore::TPtr& ev);
    NTabletFlatExecutor::ITransaction* CreateTxProgressIncrementalRestore(TEvPrivate::TEvProgressIncrementalRestore::TPtr& ev);

    // Transaction lifecycle constructor functions
    NTabletFlatExecutor::ITransaction* CreateTxProgressIncrementalRestore(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev, const TActorContext& ctx);
    NTabletFlatExecutor::ITransaction* CreateTxProgressIncrementalRestore(TTxId completedTxId, const TActorContext& ctx);

    // Pipe pool for TEvIncrementalRestoreSrcCreateRequest; entityId is the restore long-op id.
    TDedicatedPipePool<TIncrementalRestoreOpId> IncrementalRestorePipes;
    NTabletFlatExecutor::ITransaction* CreatePipeRetry(TIncrementalRestoreOpId restoreOpId, TTabletId tabletId);
    void RetryIncrementalRestorePipe(TIncrementalRestoreOpId restoreOpId, TTabletId tabletId, const TActorContext& ctx);

    // Notification function for incremental restore operation completion
    void NotifyIncrementalRestoreOperationCompleted(const TOperationId& operationId, const TActorContext& ctx);

    NTabletFlatExecutor::ITransaction* CreateTxIncrementalRestoreResponse(TEvDataShard::TEvProposeTransactionResult::TPtr& ev);

    void ResumeCdcStreamScans(const TVector<TPathId>& ids, const TActorContext& ctx);

    void PersistCdcStreamScanShardStatus(NIceDb::TNiceDb& db, const TPathId& streamPathId, const TShardIdx& shardIdx,
        const TCdcStreamInfo::TShardStatus& status);
    void RemoveCdcStreamScanShardStatus(NIceDb::TNiceDb& db, const TPathId& streamPathId, const TShardIdx& shardIdx);
    // } // NCdcStreamScan

    // statistics
    TTabletId StatisticsAggregatorId;
    TActorId SAPipeClientId;
    ui64 SendStatsIntervalSecondsDedicated = 5;
    ui64 SendStatsIntervalSecondsServerless = 240;

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr&, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvSendBaseStatsToSA::TPtr& ev, const TActorContext& ctx);

    void InitializeStatistics(const TActorContext& ctx);
    void ResolveSA();
    void ConnectToSA();
    TDuration SendBaseStatsToSA();

    void ConfigureShredManager(const NKikimrConfig::TDataErasureConfig& config);
    void StartStopShred();
    void InitRootShred();
    void RunRootShred();

    // storage space state of the database's storage pools, reported by BS_CONTROLLER through the local NodeWarden
    std::map<TPathId, std::set<TPathId>> DatabaseSpaceScopes; // database key -> hosted domains with this key
    bool DatabaseSpaceSubscriptionsActive = false; // subscriptions are maintained once the schemeshard is active
    struct TTxUpdateStorageSpaceState;
    void UnsubscribeFromDatabaseSpace();
    void Handle(TEvBlobStorage::TEvControllerDatabaseSpaceState::TPtr& ev, const TActorContext& ctx);

public:
    // to be called when the set of hosted domains changes (subscribes to space state of the databases)
    void UpdateDatabaseSpaceSubscriptions();

    void ChangeStreamShardsCount(i64 delta) override;
    void ChangeStreamShardsQuota(i64 delta) override;
    void ChangeStreamReservedStorageCount(i64 delta) override;
    void ChangeStreamReservedStorageQuota(i64 delta) override;
    void ChangeDiskSpaceTablesDataBytes(i64 delta) override;
    void ChangeDiskSpaceTablesIndexBytes(i64 delta) override;
    void ChangeDiskSpaceTablesTotalBytes(i64 delta) override;
    void AddDiskSpaceTables(EUserFacingStorageType storageType, ui64 data, ui64 index) override;
    void ChangeDiskSpaceTopicsTotalBytes(ui64 value) override;
    void ChangeDiskSpaceHardQuotaBytes(i64 delta) override;
    void ChangeDiskSpaceSoftQuotaBytes(i64 delta) override;
    void AddDiskSpaceSoftQuotaBytes(EUserFacingStorageType storageType, ui64 addend) override;
    void ChangeSmallBlobsVolumeBytes(i64 delta) override;
    void ChangeSmallBlobsCount(i64 delta) override;
    void ChangeSmallBlobsVolumeHardQuotaBytes(i64 delta) override;
    void ChangeSmallBlobsVolumeSoftQuotaBytes(i64 delta) override;
    void ChangeSmallBlobsCountHardQuota(i64 delta) override;
    void ChangeSmallBlobsCountSoftQuota(i64 delta) override;
    void ChangeSimpleCounter(ESimpleCounters counter, i64 delta) override;
    void ChangePathCount(i64 delta) override;
    void SetPathCount(ui64 value) override;
    void SetPathsQuota(ui64 value) override;
    void ChangeShardCount(i64 delta) override;
    void SetShardCount(ui64 value) override;
    void SetShardsQuota(ui64 value) override;

    NLogin::TLoginProvider LoginProvider;

    THolder<TRootShredManager> RootShredManager = nullptr;
    THolder<TTenantShredManager> TenantShredManager = nullptr;

    THashSet<TActorId> RunningContinuousBackupCleaners;

private:
    void OnDetach(const TActorContext &ctx) override;
    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx) override;
    void OnActivateExecutor(const TActorContext &ctx) override;
    bool OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext &ctx) override;
    void DefaultSignalTabletActive(const TActorContext &ctx) override;
    void Cleanup(const TActorContext &ctx);
    void Enqueue(STFUNC_SIG) override;
    void Die(const TActorContext &ctx) override;

    bool ReassignChannelsEnabled() const override {
        return true;
    }

    const TDomainsInfo::TDomain& GetDomainDescription(const TActorContext &ctx) const;
    NKikimrSubDomains::TProcessingParams CreateRootProcessingParams(const TActorContext &ctx);
    static NTabletPipe::TClientConfig GetPipeClientConfig();

public:
    static const NKikimrConfig::TDomainsConfig& GetDomainsConfig();

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::FLAT_SCHEMESHARD_ACTOR;
    }

    TSchemeShard(const TActorId &tablet, TTabletStorageInfo *info);
    ~TSchemeShard();

    //TTabletId TabletID() const { return TTabletId(ITablet::TabletID()); }
    TTabletId SelfTabletId() const { return TTabletId(ITablet::TabletID()); }

    STFUNC(StateInit);
    STFUNC(StateConfigure);
    STFUNC(StateWork);
    STFUNC(BrokenState);

    // A helper that enforces write-only access to the internal DB (reads must be done from the
    // internal structures)
    class TRwTxBase : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    protected:
        TDuration ExecuteDuration;

    protected:
        TRwTxBase(TSchemeShard* self) : TBase(self) {}

    public:
        virtual ~TRwTxBase() {}

        bool Execute(NTabletFlatExecutor::TTransactionContext &txc, const TActorContext &ctx) override;
        void Complete(const TActorContext &ctx) override;

        virtual void DoExecute(NTabletFlatExecutor::TTransactionContext &txc, const TActorContext &ctx) = 0;
        virtual void DoComplete(const TActorContext &ctx) = 0;
    };
};

// One registry entry: the TFeatureFlags field, the native bool it feeds and
// whether the member is boot-only (baked at boot, skipped on config delivery).
struct TFeatureFlagBinding {
    TStringBuf ConfigName;
    bool TSchemeShard::*Member;
    bool BootOnly;
};

// The single registry of the schemeshard-consumed feature flags: walked by
// the boot bake, ApplyConsoleConfigs and the DevUI section — a flag missing
// here is absent everywhere. Adding a flag is one line here plus the member
// declaration.
inline constexpr TFeatureFlagBinding FeatureFlagRegistry[] = {
    {"EnableBackgroundCompaction", &TSchemeShard::EnableBackgroundCompaction, false},
    {"EnableBackgroundCompactionServerless", &TSchemeShard::EnableBackgroundCompactionServerless, false},
    {"EnableBorrowedSplitCompaction", &TSchemeShard::EnableBorrowedSplitCompaction, false},
    {"EnableMoveIndex", &TSchemeShard::EnableMoveIndex, false},
    {"EnableRebuildIndex", &TSchemeShard::EnableRebuildIndex, false},
    {"EnableAlterDatabaseCreateHiveFirst", &TSchemeShard::EnableAlterDatabaseCreateHiveFirst, false},
    {"EnableStatistics", &TSchemeShard::EnableStatistics, false},
    {"EnableWasmCompileController", &TSchemeShard::EnableWasmCompileController, false},
    {"EnableServerlessExclusiveDynamicNodes", &TSchemeShard::EnableServerlessExclusiveDynamicNodes, false},
    {"EnableAddColumsWithDefaults", &TSchemeShard::EnableAddColumsWithDefaults, false},
    {"EnableReplaceIfExistsForExternalEntities", &TSchemeShard::EnableReplaceIfExistsForExternalEntities, false},
    {"EnableTempTables", &TSchemeShard::EnableTempTables, false},
    {"EnableUniqConstraint", &TSchemeShard::EnableInitialUniqueIndex, false},
    {"EnableAddUniqueIndex", &TSchemeShard::EnableAddUniqueIndex, false},
    {"EnableOnlineAddUniqueIndex", &TSchemeShard::EnableOnlineAddUniqueIndex, true},
    {"EnableConsistentVectorIndexBuild", &TSchemeShard::EnableConsistentVectorIndexBuild, false},
    {"EnableHnswIndex", &TSchemeShard::EnableHnswIndex, false},
    {"EnableFulltextIndex", &TSchemeShard::EnableFulltextIndex, false},
    {"EnableCompactFulltextIndex", &TSchemeShard::EnableCompactFulltextIndex, false},
    {"EnableJsonIndex", &TSchemeShard::EnableJsonIndex, false},
    {"EnableResourcePoolsOnServerless", &TSchemeShard::EnableResourcePoolsOnServerless, false},
    {"EnableExternalDataSourcesOnServerless", &TSchemeShard::EnableExternalDataSourcesOnServerless, false},
    {"EnableDataErasure", &TSchemeShard::EnableShred, false},
    {"EnableExternalSourceSchemaInference", &TSchemeShard::EnableExternalSourceSchemaInference, false},
    {"EnableVectorIndexTtl", &TSchemeShard::EnableVectorIndexTtl, false},
};

} // namespace NSchemeShard
} // namespace NKikimr
