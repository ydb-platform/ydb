#pragma once

#include "client_base.h"

#include <yt/yt/client/api/client.h>

#include <yt/yt/core/misc/lazy_ptr.h>

#include <yt/yt/core/rpc/public.h>

namespace NYT::NApi::NRpcProxy {

////////////////////////////////////////////////////////////////////////////////

class TClient
    : public virtual NApi::IClient
    , public TClientBase
    , public NApi::TClusterAwareClientBase
{
public:
    TClient(
        TConnectionPtr connection,
        const TClientOptions& options);

    void Terminate() override;
    const NTabletClient::ITableMountCachePtr& GetTableMountCache() override;
    const NChaosClient::IReplicationCardCachePtr& GetReplicationCardCache() override;
    const NTransactionClient::ITimestampProviderPtr& GetTimestampProvider() override;
    const TClientOptions& GetOptions() override;

    // Transactions.
    NApi::ITransactionPtr AttachTransaction(
        NTransactionClient::TTransactionId transactionId,
        const NApi::TTransactionAttachOptions& options) override;

    NApi::IPrerequisitePtr AttachPrerequisite(
        NPrerequisiteClient::TPrerequisiteId prerequisiteId,
        const NApi::TPrerequisiteAttachOptions& options) override;

    // Tables.
    TFuture<void> MountTable(
        const NYPath::TYPath& path,
        const NApi::TMountTableOptions& options) override;

    TFuture<void> UnmountTable(
        const NYPath::TYPath& path,
        const NApi::TUnmountTableOptions& options) override;

    TFuture<void> RemountTable(
        const NYPath::TYPath& path,
        const NApi::TRemountTableOptions& options) override;

    TFuture<void> FreezeTable(
        const NYPath::TYPath& path,
        const NApi::TFreezeTableOptions& options) override;

    TFuture<void> UnfreezeTable(
        const NYPath::TYPath& path,
        const NApi::TUnfreezeTableOptions& options) override;

    TFuture<void> CancelTabletTransition(
        NTabletClient::TTabletId tabletId,
        const NApi::TCancelTabletTransitionOptions& options) override;

    TFuture<void> ReshardTable(
        const NYPath::TYPath& path,
        const std::vector<NTableClient::TLegacyOwningKey>& pivotKeys,
        const NApi::TReshardTableOptions& options) override;

    TFuture<void> ReshardTable(
        const NYPath::TYPath& path,
        int tabletCount,
        const NApi::TReshardTableOptions& options) override;

    TFuture<std::vector<NTabletClient::TTabletActionId>> ReshardTableAutomatic(
        const NYPath::TYPath& path,
        const NApi::TReshardTableAutomaticOptions& options) override;

    TFuture<void> TrimTable(
        const NYPath::TYPath& path,
        int tabletIndex,
        i64 trimmedRowCount,
        const NApi::TTrimTableOptions& options) override;

    TFuture<void> AlterTable(
        const NYPath::TYPath& path,
        const NApi::TAlterTableOptions& options) override;

    TFuture<void> AlterTableReplica(
        NTabletClient::TTableReplicaId replicaId,
        const NApi::TAlterTableReplicaOptions& options) override;

    TFuture<NYson::TYsonString> GetTablePivotKeys(
        const NYPath::TYPath& path,
        const TGetTablePivotKeysOptions& options) override;

    TFuture<void> CreateTableBackup(
        const TBackupManifestPtr& manifest,
        const TCreateTableBackupOptions& options) override;

    TFuture<void> RestoreTableBackup(
        const TBackupManifestPtr& manifest,
        const TRestoreTableBackupOptions& options) override;

    TFuture<std::vector<NTabletClient::TTableReplicaId>> GetInSyncReplicas(
        const NYPath::TYPath& path,
        const NTableClient::TNameTablePtr& nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const NApi::TGetInSyncReplicasOptions& options) override;

    TFuture<std::vector<NTabletClient::TTableReplicaId>> GetInSyncReplicas(
        const NYPath::TYPath& path,
        const NApi::TGetInSyncReplicasOptions& options) override;

    TFuture<std::vector<NApi::TTabletInfo>> GetTabletInfos(
        const NYPath::TYPath& path,
        const std::vector<int>& tabletIndexes,
        const NApi::TGetTabletInfosOptions& options) override;

    TFuture<TGetTabletErrorsResult> GetTabletErrors(
        const NYPath::TYPath& path,
        const NApi::TGetTabletErrorsOptions& options) override;

    TFuture<std::vector<NTabletClient::TTabletActionId>> BalanceTabletCells(
        const std::string& tabletCellBundle,
        const std::vector<NYPath::TYPath>& movableTables,
        const NApi::TBalanceTabletCellsOptions& options) override;

    // Chaos.
    TFuture<NChaosClient::TReplicationCardPtr> GetReplicationCard(
        NChaosClient::TReplicationCardId replicationCardId,
        const TGetReplicationCardOptions& options = {}) override;

    TFuture<void> UpdateChaosTableReplicaProgress(
        NChaosClient::TReplicaId replicaId,
        const TUpdateChaosTableReplicaProgressOptions& options = {}) override;

    TFuture<void> AlterReplicationCard(
        NChaosClient::TReplicationCardId replicationCardId,
        const TAlterReplicationCardOptions& options = {}) override;

    TFuture<NApi::IPrerequisitePtr> AttachChaosLease(
        NChaosClient::TChaosLeaseId chaosLeaseId,
        const TChaosLeaseAttachOptions& options = {}) override;

    TFuture<NApi::IPrerequisitePtr> StartChaosLease(
        const TChaosLeaseStartOptions& options = {}) override;

    TFuture<void> PingChaosLease(
        NChaosClient::TChaosLeaseId chaosLeaseId,
        const TChaosLeasePingOptions& options = {}) override;

    TFuture<void> SetUserBanned(
        const std::string& user,
        bool isBanned,
        const TSetUserBannedOptions& options = {}) override;

    TFuture<bool> GetUserBanned(
        const std::string& user,
        const TGetUserBannedOptions& options = {}) override;

    TFuture<std::vector<std::string>> ListBannedUsers(
        const TListBannedUsersOptions& options = {}) override;

    // Distributed table client
    TFuture<ITableFragmentWriterPtr> CreateTableFragmentWriter(
        const TSignedWriteFragmentCookiePtr& cookie,
        const TTableFragmentWriterOptions& options) override;

    // Distributed file client
    IFileFragmentWriterPtr CreateFileFragmentWriter(
        const TSignedWriteFileFragmentCookiePtr& cookie,
        const TFileFragmentWriterOptions& options) override;

    // Queues.
    TFuture<TPullQueueResult> PullQueue(
        const NYPath::TRichYPath& queuePath,
        i64 offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueOptions& options = {}) override;

    TFuture<TPullQueueResult> PullQueueConsumer(
        const NYPath::TRichYPath& consumerPath,
        const NYPath::TRichYPath& queuePath,
        std::optional<i64> offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueConsumerOptions& options = {}) override;

    TFuture<void> RegisterQueueConsumer(
        const NYPath::TRichYPath& queuePath,
        const NYPath::TRichYPath& consumerPath,
        bool vital,
        const TRegisterQueueConsumerOptions& options = {}) override;

    TFuture<void> UnregisterQueueConsumer(
        const NYPath::TRichYPath& queuePath,
        const NYPath::TRichYPath& consumerPath,
        const TUnregisterQueueConsumerOptions& options = {}) override;

    TFuture<std::vector<TListQueueConsumerRegistrationsResult>> ListQueueConsumerRegistrations(
        const std::optional<NYPath::TRichYPath>& queuePath,
        const std::optional<NYPath::TRichYPath>& consumerPath,
        const TListQueueConsumerRegistrationsOptions& options = {}) override;

    TFuture<TCreateQueueProducerSessionResult> CreateQueueProducerSession(
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const NQueueClient::TQueueProducerSessionId& sessionId,
        const TCreateQueueProducerSessionOptions& options = {}) override;

    TFuture<void> RemoveQueueProducerSession(
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const NQueueClient::TQueueProducerSessionId& sessionId,
        const TRemoveQueueProducerSessionOptions& options = {}) override;

    // Files.
    TFuture<NApi::TGetFileFromCacheResult> GetFileFromCache(
        const std::string& md5,
        const NApi::TGetFileFromCacheOptions& options) override;

    TFuture<NApi::TPutFileToCacheResult> PutFileToCache(
        const NYPath::TYPath& path,
        const std::string& expectedMD5,
        const NApi::TPutFileToCacheOptions& options) override;

    TFuture<TFilePartitions> PartitionFile(
        const NYPath::TYPath& path,
        const std::vector<TFileReadRange>& ranges,
        const TPartitionFileOptions& options) override;

    TFuture<IFileReaderPtr> CreateFilePartitionReader(
        const TFilePartitionCookiePtr& cookie,
        const TReadFilePartitionOptions& options) override;

    // Security.
    TFuture<TGetCurrentUserResult> GetCurrentUser(
        const TGetCurrentUserOptions& options) override;

    TFuture<void> AddMember(
        const std::string& group,
        const std::string& member,
        const NApi::TAddMemberOptions& options) override;

    TFuture<void> RemoveMember(
        const std::string& group,
        const std::string& member,
        const NApi::TRemoveMemberOptions& options) override;

    TFuture<TCheckPermissionResponse> CheckPermission(
        const std::string& user,
        const NYPath::TYPath& path,
        NYTree::EPermission permission,
        const NApi::TCheckPermissionOptions& options) override;

    TFuture<TCheckPermissionByAclResult> CheckPermissionByAcl(
        const std::optional<std::string>& user,
        NYTree::EPermission permission,
        NYTree::INodePtr acl,
        const NApi::TCheckPermissionByAclOptions& options) override;

    // Accounting.
    TFuture<void> TransferAccountResources(
        const std::string& srcAccount,
        const std::string& dstAccount,
        NYTree::INodePtr resourceDelta,
        const TTransferAccountResourcesOptions& options) override;

    TFuture<void> TransferPoolResources(
        const std::string& srcPool,
        const std::string& dstPool,
        const std::string& poolTree,
        NYTree::INodePtr resourceDelta,
        const TTransferPoolResourcesOptions& options) override;

    TFuture<void> TransferBundleResources(
        const std::string& srcBundle,
        const std::string& dstBundle,
        NYTree::INodePtr resourceDelta,
        const TTransferBundleResourcesOptions& options) override;

    // Scheduler.
    TFuture<NScheduler::TOperationId> StartOperation(
        NScheduler::EOperationType type,
        const NYson::TYsonString& spec,
        const NApi::TStartOperationOptions& options) override;

    TFuture<void> AbortOperation(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NApi::TAbortOperationOptions& options) override;

    TFuture<void> SuspendOperation(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NApi::TSuspendOperationOptions& options) override;

    TFuture<void> ResumeOperation(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NApi::TResumeOperationOptions& options) override;

    TFuture<void> CompleteOperation(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NApi::TCompleteOperationOptions& options) override;

    TFuture<void> UpdateOperationParameters(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NYson::TYsonString& parameters,
        const NApi::TUpdateOperationParametersOptions& options) override;

    TFuture<void> PatchOperationSpec(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NScheduler::TSpecPatchList& patches,
        const NApi::TPatchOperationSpecOptions& options) override;

    TFuture<TOperation> GetOperation(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NApi::TGetOperationOptions& options) override;

    TFuture<void> DumpJobContext(
        NJobTrackerClient::TJobId jobId,
        const NYPath::TYPath& path,
        const NApi::TDumpJobContextOptions& options) override;

    TFuture<NConcurrency::IAsyncZeroCopyInputStreamPtr> GetJobInput(
        NJobTrackerClient::TJobId jobId,
        const NApi::TGetJobInputOptions& options) override;

    TFuture<NYson::TYsonString> GetJobInputPaths(
        NJobTrackerClient::TJobId jobId,
        const NApi::TGetJobInputPathsOptions& options) override;

    TFuture<NYson::TYsonString> GetJobSpec(
        NJobTrackerClient::TJobId jobId,
        const NApi::TGetJobSpecOptions& options) override;

    TFuture<TGetJobStderrResponse> GetJobStderr(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NJobTrackerClient::TJobId jobId,
        const NApi::TGetJobStderrOptions& options) override;

    TFuture<NConcurrency::IAsyncZeroCopyInputStreamPtr> GetJobTrace(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NJobTrackerClient::TJobId jobId,
        const NApi::TGetJobTraceOptions& options) override;

    TFuture<TSharedRef> GetJobFailContext(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NJobTrackerClient::TJobId jobId,
        const NApi::TGetJobFailContextOptions& options) override;

    TFuture<std::vector<TOperationEvent>> ListOperationEvents(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TListOperationEventsOptions& options) override;

    TFuture<NApi::TListOperationsResult> ListOperations(
        const NApi::TListOperationsOptions& options) override;

    TFuture<std::vector<TJobTraceMeta>> ListJobTraces(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NJobTrackerClient::TJobId jobId,
        const TListJobTracesOptions& options) override;

    TFuture<TCheckOperationPermissionResult> CheckOperationPermission(
        const std::string& user,
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NYTree::EPermission permission,
        const TCheckOperationPermissionOptions& options) override;

    TFuture<NApi::TListJobsResult> ListJobs(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NApi::TListJobsOptions&) override;

    TFuture<NYson::TYsonString> GetJob(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NJobTrackerClient::TJobId jobId,
        const NApi::TGetJobOptions& options) override;

    TFuture<void> AbandonJob(
        NJobTrackerClient::TJobId job_id,
        const NApi::TAbandonJobOptions& options) override;

    TFuture<TPollJobShellResponse> PollJobShell(
        NJobTrackerClient::TJobId jobId,
        const std::optional<std::string>& shellName,
        const NYson::TYsonString& parameters,
        const NApi::TPollJobShellOptions& options) override;

    TFuture<NConcurrency::IAsyncZeroCopyInputStreamPtr> RunJobShellCommand(
        NJobTrackerClient::TJobId jobId,
        const std::optional<std::string>& shellName,
        const std::string& command,
        const NApi::TRunJobShellCommandOptions& options) override;

    TFuture<void> AbortJob(
        NJobTrackerClient::TJobId jobId,
        const NApi::TAbortJobOptions& options) override;

    TFuture<void> DumpJobProxyLog(
        NJobTrackerClient::TJobId jobId,
        NJobTrackerClient::TOperationId operationId,
        const NYPath::TYPath& path,
        const NApi::TDumpJobProxyLogOptions& options) override;

    // Metadata.
    TFuture<NApi::TClusterMeta> GetClusterMeta(
        const NApi::TGetClusterMetaOptions&) override;

    TFuture<void> CheckClusterLiveness(
        const TCheckClusterLivenessOptions&) override;

    TFuture<NApi::TSkynetSharePartsLocationsPtr> LocateSkynetShare(
        const NYPath::TRichYPath&,
        const NApi::TLocateSkynetShareOptions&) override;

    TFuture<std::vector<NTableClient::TColumnarStatistics>> GetColumnarStatistics(
        const std::vector<NYPath::TRichYPath>& path,
        const NApi::TGetColumnarStatisticsOptions& options) override;

    TFuture<TMultiTablePartitions> PartitionTables(
        const std::vector<NYPath::TRichYPath>& paths,
        const NApi::TPartitionTablesOptions& options) override;

    TFuture<ITablePartitionReaderPtr> CreateTablePartitionReader(
        const TTablePartitionCookiePtr& tablePartitionDescriptor,
        const TReadTablePartitionOptions& options) override;

    TFuture<IFormattedTableReaderPtr> CreateFormattedTableReader(
        const NYPath::TRichYPath& path,
        const NYson::TYsonString& format,
        const TTableReaderOptions& options) override;

    TFuture<IFormattedTableReaderPtr> CreateFormattedTablePartitionReader(
        const TTablePartitionCookiePtr& cookie,
        const NYson::TYsonString& format,
        const TReadTablePartitionOptions& options) override;

    TFuture<void> TruncateJournal(
        const NYPath::TYPath& path,
        i64 rowCount,
        const NApi::TTruncateJournalOptions& options) override;

    // Administration.
    TFuture<int> BuildSnapshot(
        const NApi::TBuildSnapshotOptions& options) override;

    TFuture<TCellIdToSnapshotIdMap> BuildMasterSnapshots(
        const TBuildMasterSnapshotsOptions& options) override;

    TFuture<TCellIdToConsistentStateMap> GetMasterConsistentState(
        const TGetMasterConsistentStateOptions& options) override;

    TFuture<TSequoiaSnapshotCutoff> CaptureSequoiaSnapshotCutoff(
        const TCaptureSequoiaSnapshotCutoffOptions& options) override;

    TFuture<void> ExitReadOnly(
        NHydra::TCellId cellId,
        const TExitReadOnlyOptions& options) override;

    TFuture<void> MasterExitReadOnly(
        const TMasterExitReadOnlyOptions& options) override;

    TFuture<void> FreezeHydraPeer(
        NHydra::TCellId cellId,
        const std::string& address,
        const TFreezeHydraPeerOptions& options = {}) override;

    TFuture<void> TruncateChangelog(
        NHydra::TCellId cellId,
        const std::string& address,
        const TTruncateChangelogOptions& options = {}) override;

    TFuture<void> ScheduleRestart(
        NHydra::TCellId cellId,
        const std::string& address,
        const TScheduleRestartOptions& options = {}) override;

    TFuture<void> ResetDynamicallyPropagatedMasterCells(
        const TResetDynamicallyPropagatedMasterCellsOptions& options) override;

    TFuture<void> DiscombobulateNonvotingPeers(
        NHydra::TCellId cellId,
        const TDiscombobulateNonvotingPeersOptions& options) override;

    TFuture<void> SwitchLeader(
        NHydra::TCellId cellId,
        const std::string& newLeaderAddress,
        const TSwitchLeaderOptions& options) override;

    TFuture<void> ResetStateHash(
        NHydra::TCellId cellId,
        const TResetStateHashOptions& options) override;

    TFuture<void> GCCollect(
        const NApi::TGCCollectOptions& options) override;

    TFuture<void> KillProcess(
        const std::string& address,
        const NApi::TKillProcessOptions& options) override;

    TFuture<std::string> WriteCoreDump(
        const std::string& address,
        const NApi::TWriteCoreDumpOptions& options) override;

    TFuture<TGuid> WriteLogBarrier(
        const std::string& address,
        const TWriteLogBarrierOptions& options) override;

    TFuture<std::string> WriteOperationControllerCoreDump(
        NJobTrackerClient::TOperationId operationId,
        const NApi::TWriteOperationControllerCoreDumpOptions& options) override;

    TFuture<void> HealExecNode(
        const std::string& address,
        const THealExecNodeOptions& options) override;

    TFuture<void> SuspendCoordinator(
        NObjectClient::TCellId coordinatorCellId,
        const TSuspendCoordinatorOptions& options) override;

    TFuture<void> ResumeCoordinator(
        NObjectClient::TCellId coordinatorCellId,
        const TResumeCoordinatorOptions& options) override;

    TFuture<void> MigrateReplicationCards(
        NObjectClient::TCellId chaosCellId,
        const TMigrateReplicationCardsOptions& options) override;

    TFuture<void> SuspendChaosCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TSuspendChaosCellsOptions& options) override;

    TFuture<void> ResumeChaosCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TResumeChaosCellsOptions& options) override;

    TFuture<void> SuspendTabletCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TSuspendTabletCellsOptions& options) override;

    TFuture<void> ResumeTabletCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TResumeTabletCellsOptions& options) override;

    TFuture<TMaintenanceIdPerTarget> AddMaintenance(
        EMaintenanceComponent component,
        const std::string& address,
        EMaintenanceType type,
        const std::string& comment,
        const TAddMaintenanceOptions& options) override;

    TFuture<TMaintenanceCountsPerTarget> RemoveMaintenance(
        EMaintenanceComponent component,
        const std::string& address,
        const TMaintenanceFilter& filter,
        const TRemoveMaintenanceOptions& options) override;

    TFuture<TDisableChunkLocationsResult> DisableChunkLocations(
        const std::string& nodeAddress,
        const std::vector<TGuid>& locationUuids,
        const TDisableChunkLocationsOptions& options) override;

    TFuture<TDestroyChunkLocationsResult> DestroyChunkLocations(
        const std::string& nodeAddress,
        bool recoverUnlinkedDisks,
        const std::vector<TGuid>& locationUuids,
        const TDestroyChunkLocationsOptions& options) override;

    TFuture<TResurrectChunkLocationsResult> ResurrectChunkLocations(
        const std::string& nodeAddress,
        const std::vector<TGuid>& locationUuids,
        const TResurrectChunkLocationsOptions& options) override;

    TFuture<TRequestRestartResult> RequestRestart(
        const std::string& nodeAddress,
        const TRequestRestartOptions& options) override;

    TFuture<TCollectCoverageResult> CollectCoverage(
        const std::string& address,
        const NApi::TCollectCoverageOptions& options) override;

    // Query tracker

    TFuture<NQueryTrackerClient::TQueryId> StartQuery(
        NQueryTrackerClient::EQueryEngine engine,
        const std::string& query,
        const TStartQueryOptions& options) override;

    TFuture<void> AbortQuery(
        NQueryTrackerClient::TQueryId queryId,
        const TAbortQueryOptions& options) override;

    TFuture<TQueryResult> GetQueryResult(
        NQueryTrackerClient::TQueryId queryId,
        i64 resultIndex = 0,
        const TGetQueryResultOptions& options = {}) override;

    TFuture<IUnversionedRowsetPtr> ReadQueryResult(
        NQueryTrackerClient::TQueryId queryId,
        i64 resultIndex = 0,
        const TReadQueryResultOptions& options = {}) override;

    TFuture<TQuery> GetQuery(
        NQueryTrackerClient::TQueryId queryId,
        const TGetQueryOptions& options = {}) override;

    TFuture<TListQueriesResult> ListQueries(
        const TListQueriesOptions& options = {}) override;

    TFuture<void> AlterQuery(
        NQueryTrackerClient::TQueryId queryId,
        const TAlterQueryOptions& options = {}) override;

    TFuture<TGetQueryTrackerInfoResult> GetQueryTrackerInfo(
        const TGetQueryTrackerInfoOptions& options = {}) override;

    TFuture<TGetQueryDeclaredParametersInfoResult> GetQueryDeclaredParametersInfo(
        const TGetQueryDeclaredParametersInfoOptions& options = {}) override;

    // Authentication

    virtual TFuture<void> SetUserPassword(
        const std::string& user,
        const std::string& currentPasswordSha256,
        const std::string& newPasswordSha256,
        const TSetUserPasswordOptions& options) override;

    TFuture<TIssueTokenResult> IssueToken(
        const std::string& user,
        const std::string& passwordSha256,
        const TIssueTokenOptions& options) override;

    TFuture<void> RevokeToken(
        const std::string& user,
        const std::string& passwordSha256,
        const std::string& tokenSha256,
        const TRevokeTokenOptions& options) override;

    TFuture<TListUserTokensResult> ListUserTokens(
        const std::string& user,
        const std::string& passwordSha256,
        const TListUserTokensOptions& options) override;

    // Bundle Controller

    TFuture<NBundleControllerClient::TBundleConfigDescriptorPtr> GetBundleConfig(
        const std::string& bundleName,
        const NBundleControllerClient::TGetBundleConfigOptions& options = {}) override;

    TFuture<void> SetBundleConfig(
        const std::string& bundleName,
        const NBundleControllerClient::TBundleTargetConfigPtr& bundleConfig,
        const NBundleControllerClient::TSetBundleConfigOptions& options = {}) override;

    // Flow

    TFuture<TGetPipelineSpecResult> GetPipelineSpec(
        const NYPath::TYPath& pipelinePath,
        const TGetPipelineSpecOptions& options = {}) override;

    TFuture<TSetPipelineSpecResult> SetPipelineSpec(
        const NYPath::TYPath& pipelinePath,
        const NYson::TYsonString& spec,
        const TSetPipelineSpecOptions& options = {}) override;

    TFuture<TGetPipelineDynamicSpecResult> GetPipelineDynamicSpec(
        const NYPath::TYPath& pipelinePath,
        const TGetPipelineDynamicSpecOptions& options = {}) override;

    TFuture<TSetPipelineDynamicSpecResult> SetPipelineDynamicSpec(
        const NYPath::TYPath& pipelinePath,
        const NYson::TYsonString& spec,
        const TSetPipelineDynamicSpecOptions& options = {}) override;

    TFuture<void> StartPipeline(
        const NYPath::TYPath& pipelinePath,
        const TStartPipelineOptions& options = {}) override;

    TFuture<void> StopPipeline(
        const NYPath::TYPath& pipelinePath,
        const TStopPipelineOptions& options = {}) override;

    TFuture<void> PausePipeline(
        const NYPath::TYPath& pipelinePath,
        const TPausePipelineOptions& options = {}) override;

    TFuture<TPipelineState> GetPipelineState(
        const NYPath::TYPath& pipelinePath,
        const TGetPipelineStateOptions& options) override;

    TFuture<TGetFlowViewResult> GetFlowView(
        const NYPath::TYPath& pipelinePath,
        const NYPath::TYPath& viewPath,
        const TGetFlowViewOptions& options) override;

    TFuture<TFlowExecuteResult> FlowExecute(
        const NYPath::TYPath& pipelinePath,
        const std::string& command,
        const NYson::TYsonString& argument,
        const TFlowExecuteOptions& options = {}) override;

    // Shuffle service client
    TFuture<TSignedShuffleHandlePtr> StartShuffle(
        const std::string& account,
        int partitionCount,
        NObjectClient::TTransactionId parentTransactionId,
        const TStartShuffleOptions& options) override;

    TFuture<IRowBatchReaderPtr> CreateShuffleReader(
        const TSignedShuffleHandlePtr& shuffleHandle,
        int partitionIndex,
        std::optional<std::pair<int, int>> logicalWriterIndexRange,
        const TShuffleReaderOptions& options) override;

    TFuture<IRowBatchWriterPtr> CreateShuffleWriter(
        const TSignedShuffleHandlePtr& shuffleHandle,
        const std::string& partitionColumn,
        std::optional<int> logicalWriterIndex,
        const TShuffleWriterOptions& options) override;

private:
    const TConnectionPtr Connection_;
    const TClientOptions ClientOptions_;
    const NRpc::IChannelPtr RetryingChannel_;

    TLazyIntrusivePtr<NTabletClient::ITableMountCache> TableMountCache_;

    TLazyIntrusivePtr<NTransactionClient::ITimestampProvider> TimestampProvider_;
    NTransactionClient::ITimestampProviderPtr CreateTimestampProvider() const;

    NRpc::IChannelPtr MaybeCreateRetryingChannel(NRpc::IChannelPtr channel, bool retryProxyBanned) const;

    // Returns an RPC channel to use for API calls to the particular address (e.g.: AttachTransaction).
    // The channel is non-retrying, so should be wrapped into retrying channel on demand.
    NRpc::IChannelPtr CreateNonRetryingChannelByAddress(const std::string& address) const;

    TConnectionPtr GetRpcProxyConnection() override;
    TClientPtr GetRpcProxyClient() override;

    NRpc::IChannelPtr GetRetryingChannel() const override;
    NRpc::IChannelPtr CreateNonRetryingStickyChannel() const override;
    NRpc::IChannelPtr WrapStickyChannelIntoRetrying(NRpc::IChannelPtr underlying) const override;
    NRpc::IChannelPtr WrapNonRetryingChannel(NRpc::IChannelPtr underyling) const;
};

DEFINE_REFCOUNTED_TYPE(TClient)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NRpcProxy
