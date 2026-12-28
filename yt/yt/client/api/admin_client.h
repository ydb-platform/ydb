#pragma once

#include "client_common.h"

#include <yt/yt/client/job_tracker_client/public.h>

#include <yt/yt/client/chaos_client/public.h>

#include <yt/yt/client/transaction_client/public.h>

namespace NYT::NApi {

////////////////////////////////////////////////////////////////////////////////

struct TBuildSnapshotOptions
    : public TTimeoutOptions
{
    //! Refers either to masters or to tablet cells.
    //! If null then the primary one is assumed.
    NHydra::TCellId CellId;
    bool SetReadOnly = false;
    bool WaitForSnapshotCompletion = true;
    bool EnableAutomatonReadOnlyBarrier = true;
};

struct TBuildMasterSnapshotsOptions
    : public TTimeoutOptions
{
    bool SetReadOnly = false;
    bool WaitForSnapshotCompletion = true;
    bool EnableAutomatonReadOnlyBarrier = true;
    bool Retry = true;
};

struct TGetMasterConsistentStateOptions
    : public TTimeoutOptions
{
    //! Defaults to a cutoff selected by the primary master.
    std::optional<NHydra::TCausalTime> CausalTime;
};

struct TCaptureSequoiaSnapshotCutoffOptions
    : public TTimeoutOptions
{ };

struct TExitReadOnlyOptions
    : public TTimeoutOptions
{ };

struct TMasterExitReadOnlyOptions
    : public TTimeoutOptions
{
    bool Retry = true;
};

struct TResetDynamicallyPropagatedMasterCellsOptions
    : public TTimeoutOptions
{ };

struct TDiscombobulateNonvotingPeersOptions
    : public TTimeoutOptions
{ };

struct TSwitchLeaderOptions
    : public TTimeoutOptions
{ };

struct TResetStateHashOptions
    : public TTimeoutOptions
{
    //! If not set, random number is used.
    std::optional<ui64> NewStateHash;
};

struct TGCCollectOptions
    : public TTimeoutOptions
{
    //! Refers to master cell.
    //! If null then the primary one is assumed.
    NHydra::TCellId CellId;
};

struct TKillProcessOptions
    : public TTimeoutOptions
{
    int ExitCode = 42;
};

struct TWriteCoreDumpOptions
    : public TTimeoutOptions
{ };

struct TWriteLogBarrierOptions
    : public TTimeoutOptions
{
    std::string Category;
};

struct TWriteOperationControllerCoreDumpOptions
    : public TTimeoutOptions
{ };

struct THealExecNodeOptions
    : public TTimeoutOptions
{
    std::vector<std::string> Locations;
    std::vector<std::string> AlertTypesToReset;
    bool ForceReset = false;
};

struct TSuspendCoordinatorOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{ };

struct TResumeCoordinatorOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{ };

struct TMigrateReplicationCardsOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{
    NObjectClient::TCellId DestinationCellId;
    std::vector<NChaosClient::TReplicationCardId> ReplicationCardIds;
};

struct TSuspendChaosCellsOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{ };

struct TResumeChaosCellsOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{ };

struct TSuspendTabletCellsOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{ };

struct TResumeTabletCellsOptions
    : public TTimeoutOptions
    , public TMutatingOptions
{ };

struct TDisableChunkLocationsOptions
    : public TTimeoutOptions
{ };

struct TDisableChunkLocationsResult
{
    std::vector<TGuid> LocationUuids;
};

struct TDestroyChunkLocationsOptions
    : public TTimeoutOptions
{ };

struct TDestroyChunkLocationsResult
{
    std::vector<TGuid> LocationUuids;
};

struct TResurrectChunkLocationsOptions
    : public TTimeoutOptions
{ };

struct TResurrectChunkLocationsResult
{
    std::vector<TGuid> LocationUuids;
};

struct TMasterConsistentState
{
    i64 SequenceNumber;
    int SegmentId;
};

using TCellIdToSnapshotIdMap = THashMap<NHydra::TCellId, int>;
using TCellIdToConsistentStateMap = THashMap<NHydra::TCellId, TMasterConsistentState>;

struct TSequoiaSnapshotCutoff
{
    NHydra::TCausalTime MasterCausalTime;
    NTransactionClient::TTimestamp GroundTimestamp;
};

struct TAddMaintenanceOptions
    : public TTimeoutOptions
{ };

struct TMaintenanceFilter
{
    struct TByUser
    {
        struct TAll
        { };

        struct TMine
        { };
    };

    // Empty means no filtering by id.
    std::vector<TMaintenanceId> Ids;
    std::optional<EMaintenanceType> Type;
    std::variant<TByUser::TAll, TByUser::TMine, std::string> User;
};

struct TRemoveMaintenanceOptions
    : public TTimeoutOptions
{ };

struct TRequestRestartOptions
    : public TTimeoutOptions
{ };

struct TRequestRestartResult
{ };

struct TCollectCoverageOptions
    : public TTimeoutOptions
{ };

struct TCollectCoverageResult
{
    std::string CoverageMap;
};

struct TFreezeHydraPeerOptions
    : public TTimeoutOptions
{
    int Term;
};

struct TTruncateChangelogOptions
    : public TTimeoutOptions
{
    i64 LastSequenceNumber;
};

struct TScheduleRestartOptions
    : public TTimeoutOptions
{ };

////////////////////////////////////////////////////////////////////////////////

struct IAdminClient
{
    virtual ~IAdminClient() = default;

    virtual TFuture<int> BuildSnapshot(
        const TBuildSnapshotOptions& options = {}) = 0;

    virtual TFuture<TCellIdToSnapshotIdMap> BuildMasterSnapshots(
        const TBuildMasterSnapshotsOptions& options = {}) = 0;

    virtual TFuture<TCellIdToConsistentStateMap> GetMasterConsistentState(
        const TGetMasterConsistentStateOptions& options = {}) = 0;

    virtual TFuture<TSequoiaSnapshotCutoff> CaptureSequoiaSnapshotCutoff(
        const TCaptureSequoiaSnapshotCutoffOptions& options = {}) = 0;

    virtual TFuture<void> ExitReadOnly(
        NHydra::TCellId cellId,
        const TExitReadOnlyOptions& options = {}) = 0;

    virtual TFuture<void> MasterExitReadOnly(
        const TMasterExitReadOnlyOptions& options = {}) = 0;

    virtual TFuture<void> FreezeHydraPeer(
        NHydra::TCellId cellId,
        const std::string& address,
        const TFreezeHydraPeerOptions& options = {}) = 0;

    virtual TFuture<void> TruncateChangelog(
        NHydra::TCellId cellId,
        const std::string& address,
        const TTruncateChangelogOptions& options = {}) = 0;

    virtual TFuture<void> ScheduleRestart(
        NHydra::TCellId cellId,
        const std::string& address,
        const TScheduleRestartOptions& options = {}) = 0;

    virtual TFuture<void> ResetDynamicallyPropagatedMasterCells(
        const TResetDynamicallyPropagatedMasterCellsOptions& options = {}) = 0;

    virtual TFuture<void> DiscombobulateNonvotingPeers(
        NHydra::TCellId cellId,
        const TDiscombobulateNonvotingPeersOptions& options = {}) = 0;

    virtual TFuture<void> SwitchLeader(
        NHydra::TCellId cellId,
        const std::string& newLeaderAddress,
        const TSwitchLeaderOptions& options = {}) = 0;

    virtual TFuture<void> ResetStateHash(
        NHydra::TCellId cellId,
        const TResetStateHashOptions& options = {}) = 0;

    virtual TFuture<void> GCCollect(
        const TGCCollectOptions& options = {}) = 0;

    virtual TFuture<void> KillProcess(
        const std::string& address,
        const TKillProcessOptions& options = {}) = 0;

    virtual TFuture<std::string> WriteCoreDump(
        const std::string& address,
        const TWriteCoreDumpOptions& options = {}) = 0;

    virtual TFuture<TGuid> WriteLogBarrier(
        const std::string& address,
        const TWriteLogBarrierOptions& options) = 0;

    virtual TFuture<std::string> WriteOperationControllerCoreDump(
        NJobTrackerClient::TOperationId operationId,
        const TWriteOperationControllerCoreDumpOptions& options = {}) = 0;

    virtual TFuture<void> HealExecNode(
        const std::string& address,
        const THealExecNodeOptions& options = {}) = 0;

    virtual TFuture<void> SuspendCoordinator(
        NObjectClient::TCellId coordinatorCellId,
        const TSuspendCoordinatorOptions& options = {}) = 0;

    virtual TFuture<void> ResumeCoordinator(
        NObjectClient::TCellId coordinatorCellId,
        const TResumeCoordinatorOptions& options = {}) = 0;

    virtual TFuture<void> MigrateReplicationCards(
        NObjectClient::TCellId chaosCellId,
        const TMigrateReplicationCardsOptions& options = {}) = 0;

    virtual TFuture<void> SuspendChaosCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TSuspendChaosCellsOptions& options = {}) = 0;

    virtual TFuture<void> ResumeChaosCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TResumeChaosCellsOptions& options = {}) = 0;

    virtual TFuture<void> SuspendTabletCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TSuspendTabletCellsOptions& options = {}) = 0;

    virtual TFuture<void> ResumeTabletCells(
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TResumeTabletCellsOptions& options = {}) = 0;

    virtual TFuture<TMaintenanceIdPerTarget> AddMaintenance(
        EMaintenanceComponent component,
        const std::string& address,
        EMaintenanceType type,
        const std::string& comment,
        const TAddMaintenanceOptions& options = {}) = 0;

    virtual TFuture<TMaintenanceCountsPerTarget> RemoveMaintenance(
        EMaintenanceComponent component,
        const std::string& address,
        const TMaintenanceFilter& filter,
        const TRemoveMaintenanceOptions& options = {}) = 0;

    virtual TFuture<TDisableChunkLocationsResult> DisableChunkLocations(
        const std::string& nodeAddress,
        const std::vector<TGuid>& locationUuids,
        const TDisableChunkLocationsOptions& options = {}) = 0;

    virtual TFuture<TDestroyChunkLocationsResult> DestroyChunkLocations(
        const std::string& nodeAddress,
        bool recoverUnlinkedDisks,
        const std::vector<TGuid>& locationUuids,
        const TDestroyChunkLocationsOptions& options = {}) = 0;

    virtual TFuture<TResurrectChunkLocationsResult> ResurrectChunkLocations(
        const std::string& nodeAddress,
        const std::vector<TGuid>& locationUuids,
        const TResurrectChunkLocationsOptions& options = {}) = 0;

    virtual TFuture<TRequestRestartResult> RequestRestart(
        const std::string& nodeAddress,
        const TRequestRestartOptions& options = {}) = 0;

    virtual TFuture<TCollectCoverageResult> CollectCoverage(
        const std::string& address,
        const TCollectCoverageOptions& options = {}) = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi
