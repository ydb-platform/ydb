#pragma once

#include <yt/yt/core/misc/public.h>

#include <yt/yt/client/job_tracker_client/public.h>

namespace NYT::NScheduler {

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

class TSpecPatch;

} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_STRONG_TYPEDEF(TAllocationId, TGuid);

extern const TAllocationId NullAllocationId;

////////////////////////////////////////////////////////////////////////////////

using NJobTrackerClient::TJobId;
using NJobTrackerClient::TOperationId;

DEFINE_ENUM(EOperationType,
    (Map)
    (Merge)
    (Erase)
    (Sort)
    (Reduce)
    (MapReduce)
    (RemoteCopy)
    (JoinReduce)
    (Vanilla)
);

DEFINE_ENUM(EOperationState,
    (None)
    (Starting)
    (Orphaned)
    (WaitingForAgent)
    (Initializing)
    (Preparing)
    (Materializing)
    (ReviveInitializing)
    (Reviving)
    (RevivingJobs)
    (Pending)
    (Running)
    (Completing)
    (Completed)
    (Aborting)
    (Aborted)
    (Failing)
    (Failed)
);

YT_DEFINE_ERROR_ENUM(
    ((NoSuchOperation)                        (200))
    ((InvalidOperationState)                  (201))
    ((TooManyOperations)                      (202))
    ((NoSuchAllocation)                       (203))
    ((AgentRevoked)                           (204))
    ((OperationFailedOnJobRestart)            (210))
    ((OperationFailedWithInconsistentLocking) (211))
    ((OperationControllerCrashed)             (212))
    ((TestingError)                           (213))
    ((PoolTreesAreUnspecified)                (214))
    ((MaxFailedJobsLimitExceeded)             (215))
    ((OperationFailedToPrepare)               (216))
    ((WatcherHandlerFailed)                   (217))
    ((MasterDisconnected)                     (218))
    ((NoSuchJobShell)                         (219))
    ((JobResourceLimitsRestrictionsViolated)  (220))
    ((CannotUseBothAclAndAco)                 (221))
    ((GangOperationsAllowedOnlyInFifoPools)   (222))
    ((OperationLaunchedInNonexistentPool)     (223))
    ((OperationHasNoController)               (224))
    ((AgentUnregistered)                      (225))
);

DEFINE_ENUM(EUnavailableChunkAction,
    (Fail)
    (Skip)
    (Wait)
);

DEFINE_ENUM(ESchemaInferenceMode,
    (Auto)
    (FromInput)
    (FromOutput)
);

// NB(eshcherbin): This enum must be synchronized at schedulers ans CAs.
// If you change it, you must bump the controller agent tracker service protocol version!
// COMPAT(eshcherbin): Remove NodeFairShareTreeChanged in favor of NodePoolTreeChanged.
DEFINE_ENUM(EAbortReason,
    ((None)                                  (  0))
    ((Scheduler)                             (  1))
    ((FailedChunks)                          (  2))
    ((ResourceOverdraft)                     (  3))
    ((Other)                                 (  4))
    ((Preemption)                            (  5))
    ((UserRequest)                           (  6))
    ((NodeOffline)                           (  7))
    ((WaitingTimeout)                        (  8))
    ((AccountLimitExceeded)                  (  9))
    ((GetSpecFailed)                         ( 10))
    // COMPAT(pogorelov): Keep this value readable in job reports and snapshots.
    ((Unknown)                               ( 11))
    ((RevivalConfirmationTimeout)            ( 12))
    ((IntermediateChunkLimitExceeded)        ( 13))
    ((NodeBanned)                            ( 14))
    ((SpeculativeRunWon)                     ( 15))
    ((SpeculativeRunLost)                    ( 16))
    ((ChunkMappingInvalidated)               ( 17))
    ((NodeWithDisabledJobs)                  ( 18))
    ((NodeSchedulingSegmentChanged)          ( 19))
    ((NodeFairShareTreeChanged)              ( 20))
    ((JobOnUnexpectedNode)                   ( 21))
    ((ShallowMergeFailed)                    ( 22))
    ((InconsistentJobState)                  ( 23))
    ((AllocationFinished)                    ( 24))
    ((OperationFailed)                       ( 25))
    ((JobRevivalDisabled)                    ( 26))
    ((BannedInTentativeTree)                 ( 27))
    ((DisappearedFromNode)                   ( 28))
    ((Unconfirmed)                           ( 29))
    ((OperationSuspended)                    ( 30))
    ((ProbingRunWon)                         ( 31))
    ((ProbingRunLost)                        ( 32))
    ((ProbingToUnsuccessfulJob)              ( 33))
    ((JobProxyFailed)                        ( 34))
    ((InterruptionTimeout)                   ( 35))
    ((NodeResourceOvercommit)                ( 36))
    ((ProbingCompetitorResultLost)           ( 37))
    ((SpeculativeCompetitorResultLost)       ( 38))
    ((JobTreatmentFailed)                    ( 39))
    ((JobTreatmentResultLost)                ( 40))
    ((JobTreatmentToUnsuccessfulJob)         ( 41))
    ((JobTreatmentRunLost)                   ( 42))
    ((JobTreatmentRunWon)                    ( 43))
    ((OperationCompleted)                    ( 44))
    ((OperationAborted)                      ( 45))
    ((OperationFinished)                     ( 46))
    ((JobMemoryThrashing)                    ( 47))
    ((InterruptionUnsupported)               ( 48))
    ((Abandoned)                             ( 49))
    ((NonexistentPoolTree)                   ( 51))
    ((WrongSchedulingSegmentModule)          ( 52))
    ((UnresolvedNodeId)                      ( 53))
    ((RootVolumePreparationFailed)           ( 54))
    ((InterruptionFailed)                    ( 55))
    ((OperationIncarnationChanged)           ( 56))
    ((AddressResolveFailed)                  ( 57))
    ((UnexpectedNodeJobPhase)                ( 58))
    ((JobCountChangedByUserRequest)          ( 59))
    ((NbdError)                              ( 60))
    ((NodePoolTreeChanged)                   ( 61))
    ((UserSlotDisabled)                      ( 62))
    ((JobLogDirectoryNotPrepared)            ( 63))
    ((OverlayLayerPreparationFailed)         ( 64))
    ((JobNotKnown)                           ( 65))
    ((UnrecognizedAbortReason)               ( 66))
    ((SchedulingFirst)                       (100))
    ((SchedulingTimeout)                     (101))
    ((SchedulingResourceOvercommit)          (102))
    ((SchedulingOperationSuspended)          (103))
    ((SchedulingJobSpecThrottling)           (104))
    ((SchedulingOther)                       (105))
    ((SchedulingOperationDisabled)           (106))
    ((SchedulingOperationIsNotAlive)         (107))
    ((SchedulingLast)                        (199))
    ((JobCollectiveDisbanded)                (200))
    ((AllTargetNodesFailed)                  (201))
    ((ReaderThrottlingFailed)                (202))
    ((MasterCommunicationFailed)             (203))
    ((MasterNotConnected)                    (204))
    ((ReaderTimeout)                         (205))
    ((ReaderRetryCountLimitExceeded)         (206))
    ((ChunkBlockFetchFailed)                 (207))
    ((ChunkMetaFetchFailed)                  (208))
    ((AutoRepairFailed)                      (209))
    ((ConfigCreationFailed)                  (210))
    ((SlotNotFound)                          (211))
    ((JobEnvironmentDisabled)                (212))
    ((ArtifactCopyingFailed)                 (213))
    ((ArtifactDownloadFailed)                (214))
    ((NodeDirectoryPreparationFailed)        (215))
    ((SlotLocationDisabled)                  (216))
    ((NoLayerLocationAvailable)              (217))
    ((NotEnoughDiskSpace)                    (218))
    ((MemoryCheckFailed)                     (219))
    ((FailedToStartContainer)                (220))
    ((CannotResolveBinary)                   (221))
    ((ResolveTimedOut)                       (222))
    ((JobProxyPreparationTimeout)            (223))
    ((JobPreparationTimeout)                 (224))
    ((GpuCheckCommandFailed)                 (225))
    ((GpuLayerNotFetched)                    (226))
    ((JobNotRunning)                         (227))
    ((ArtifactFetchFailed)                   (228))
    ((UserJobPortoApiError)                  (229))
    ((CannotStartProcess)                    (230))
    ((JobProxySupervisorCommunicationFailed) (231))
    ((JobProxyResultReportFailed)            (232))
    ((JobProxyResourcesUpdateFailed)         (233))
    ((JobProxyGetJobSpecFailed)              (234))
    ((JobProxyInvalidSpecVersion)            (235))
    ((JobProxyPortoManagementFailed)         (236))
    ((ControllerAgentDescriptorNotFound)     (237))
    ((JobRemovedByControllerAgent)           (238))
);

DEFINE_ENUM_UNKNOWN_VALUE(EAbortReason, UnrecognizedAbortReason);

DEFINE_ENUM(EInterruptionReason,
    ((None)                (0))
    ((Preemption)          (1))
    ((UserRequest)         (2))
    ((JobSplit)            (3))
    ((Unknown)             (4))
    ((JobsDisabledOnNode)  (5))
    ((NbdDeviceStopping)   (6))
);

DEFINE_ENUM_UNKNOWN_VALUE(EInterruptionReason, Unknown);

DEFINE_ENUM(EAutoMergeMode,
    (Disabled)
    (Relaxed)
    (Economy)
    (Manual)
);

DECLARE_REFCOUNTED_CLASS(TOperationCache)

DECLARE_REFCOUNTED_STRUCT(TSpecPatch);
using TSpecPatchList = std::vector<TSpecPatchPtr>;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler
