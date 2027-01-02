#pragma once
#include "defs.h"

#include "blobstorage_pdisk_category.h"
#include "blobstorage_relevance.h"
#include "blobstorage_write_source.h"
#include "boot_type.h"
#include "events.h"
#include "tablet_types.h"
#include "logoblob.h"

// Tablet-storage descriptor types (TTabletStorageInfo & friends) live here
// now; kept included so every existing blobstorage.h user still sees them.
#include "blobstorage_tablet_types.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/base/blobstorage_grouptype.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/base/blobstorage_common.h>
#include <ydb/core/protos/blobstorage_base.pb.h>
#include <ydb/core/protos/blobstorage_base3.pb.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <ydb/library/actors/wilson/wilson_trace.h>
#include <library/cpp/lwtrace/shuttle.h>
#include <ydb/library/actors/util/rope.h>
#include <ydb/library/actors/util/shared_data_rope_backend.h>

#include <util/stream/str.h>
#include <util/generic/xrange.h>

#include <optional>

namespace NWilson {
    class TSpan;
} // NWilson

namespace NKikimr {

struct TBridgeProxyPoolCounters;
struct TReplicationQueues;

namespace NRepl {
    struct TProxyStat;
}

static constexpr ui32 MaxProtobufSize = 67108000;
static constexpr ui32 MaxVDiskBlobSize = 10 << 20; // 10 megabytes
static constexpr ui32 MaxVMultiPutItemSize = 512 << 10; // including the disk blob header
static constexpr ui64 MaxCollectGarbageFlagsPerMessage = 10000;

static constexpr TDuration VDiskCooldownTimeout = TDuration::Seconds(15);
static constexpr TDuration VDiskCooldownTimeoutOnProxy = TDuration::Seconds(12);

inline ui32 GroupIDFromBlobStorageProxyID(TActorId actorId) {
    ui32 blobStorageGroup = ui32(
        ((actorId.RawX1() >> (7 * 8)) & 0xff) |
        (((actorId.RawX2() >> (0 * 8)) & 0xff) << 8) |
        (((actorId.RawX2() >> (1 * 8)) & 0xff) << 16) |
        (((actorId.RawX2() >> (2 * 8)) & 0xff) << 24));
    Y_ABORT_UNLESS(MakeBlobStorageProxyID(blobStorageGroup) == actorId);
    return blobStorageGroup;
}

inline IEventHandle *CreateEventForBSProxy(TActorId sender, TActorId recipient, IEventBase *ev, ui64 cookie,
        NWilson::TTraceId traceId = {}) {
    std::unique_ptr<IEventBase> ptr(ev);
    const ui32 flags = NActors::IEventHandle::FlagTrackDelivery | NActors::IEventHandle::FlagForwardOnNondelivery;
    const TActorId nw = MakeBlobStorageNodeWardenID(sender.NodeId());
    return IEventHandle::New(recipient, sender, ptr.release(), flags, cookie, &nw, std::move(traceId));
}

inline IEventHandle *CreateEventForBSProxy(TActorId sender, ui32 groupId, IEventBase *ev, ui64 cookie, NWilson::TTraceId traceId = {}) {
    return CreateEventForBSProxy(sender, MakeBlobStorageProxyID(groupId), ev, cookie, std::move(traceId));
}

inline IEventHandle *CreateEventForBSProxy(TActorId sender, TGroupId groupId, IEventBase *ev, ui64 cookie, NWilson::TTraceId traceId = {}) {
    return CreateEventForBSProxy(sender, MakeBlobStorageProxyID(groupId), ev, cookie, std::move(traceId));
}

inline bool SendToBSProxy(TActorId sender, TActorId recipient, IEventBase *ev, ui64 cookie = 0, NWilson::TTraceId traceId = {}) {
    return TActivationContext::Send(CreateEventForBSProxy(sender, recipient, ev, cookie, std::move(traceId)));
}

inline bool SendToBSProxy(const TActorContext &ctx, TActorId recipient, IEventBase *ev, ui64 cookie = 0,
        NWilson::TTraceId traceId = {}) {
    return ctx.Send(CreateEventForBSProxy(ctx.SelfID, recipient, ev, cookie, std::move(traceId)));
}

inline bool SendToBSProxy(TActorId sender, ui32 groupId, IEventBase *ev, ui64 cookie = 0, NWilson::TTraceId traceId = {}) {
    return TActivationContext::Send(CreateEventForBSProxy(sender, groupId, ev, cookie, std::move(traceId)));
}

inline bool SendToBSProxy(const TActorContext &ctx, ui32 groupId, IEventBase *ev, ui64 cookie = 0,
        NWilson::TTraceId traceId = {}) {
    return ctx.Send(CreateEventForBSProxy(ctx.SelfID, groupId, ev, cookie, std::move(traceId)));
}

inline bool SendToBSProxy(TActorId sender, TGroupId groupId, IEventBase *ev, ui64 cookie = 0, NWilson::TTraceId traceId = {}) {
    return TActivationContext::Send(CreateEventForBSProxy(sender, groupId, ev, cookie, std::move(traceId)));
}

inline bool SendToBSProxy(const TActorContext &ctx, TGroupId groupId, IEventBase *ev, ui64 cookie = 0,
        NWilson::TTraceId traceId = {}) {
    return ctx.Send(CreateEventForBSProxy(ctx.SelfID, groupId, ev, cookie, std::move(traceId)));
}

// A block with generation Max<ui32>() is the persistent tombstone of a complete tablet deletion:
// Hive sets it (see THive::BlockStorageForDelete) right before collecting the tablet's data, and
// afterwards nothing can ever be written for that tablet again. All its blobs can be collected
// even if the hard barrier that Hive sends next has already been compacted away.
inline constexpr bool IsCompleteTabletDeletionBlock(ui32 blockedGeneration) {
    return blockedGeneration == Max<ui32>();
}

struct TEvBlobStorage {
    enum EEv {
        // user <-> proxy interface
        EvPut = EventSpaceBegin(TKikimrEvents::ES_BLOBSTORAGE), /// 268 632 064
        EvGet,
        EvBlock,
        EvDiscover,
        EvRange,
        EvProbe,
        EvCollectGarbage,
        EvStatus,
        EvVBaldSyncLog,
        EvPatch,
        EvInplacePatch,
        EvAssimilate,

        EvGetQueuesInfo,     // for debugging purposes
        EvGetBlock,
        EvCheckIntegrity,

        EvExplicitMultiPut, // for debugging purposes

        //
        EvPutResult = EvPut + 512,                              /// 268 632 576
        EvGetResult,
        EvBlockResult,
        EvDiscoverResult,
        EvRangeResult,
        EvProbeResult,
        EvCollectGarbageResult,
        EvStatusResult,
        EvVBaldSyncLogResult,
        EvPatchResult,
        EvInplacePatchResult,
        EvAssimilateResult,

        EvQueuesInfo,  // for debugging purposes
        EvGetBlockResult,
        EvCheckIntegrityResult,

        // proxy <-> vdisk interface
        EvVPut = EvPut + 2 * 512,                               /// 268 633 088
        EvVGet,
        EvVBlock,
        EvVGetBlock,
        EvVCollectGarbage,
        EvVGetBarrier,
        EvVReadyNotify,
        EvVStatus,
        EvVDbStat,
        EvVCheckReadiness,
        EvVCompact,                                             /// 268 633 098
        EvVMultiPut,
        EvVMovedPatch,
        EvVPatchStart,
        EvVPatchDiff,
        EvVPatchXorDiff,
        EvVDefrag,
        EvVInplacePatch,
        EvVAssimilate,
        EvVTakeSnapshot,
        EvVReleaseSnapshot,

        EvVPutResult = EvPut + 3 * 512,                         /// 268 633 600
        EvVGetResult,
        EvVBlockResult,
        EvVGetBlockResult,
        EvVCollectGarbageResult,
        EvVGetBarrierResult,
        EvVStatusResult,
        EvVDbStatResult,
        EvVWindowChange,
        EvVCheckReadinessResult,
        EvVCompactResult,
        EvVMultiPutResult,
        EvVMovedPatchResult,
        EvVPatchFoundParts,
        EvVPatchXorDiffResult,
        EvVPatchResult,
        EvVDefragResult,
        EvVInplacePatchResult,
        EvVAssimilateResult,
        EvVTakeSnapshotResult,
        EvVReleaseSnapshotResult,

        // vdisk <-> vdisk interface
        EvVDisk = EvPut + 4 * 512,                              /// 268 634 112
        EvVSync,
        EvVSyncFull,
        EvVSyncGuid,
        EvVDiskLeaderElectionHello,
        EvVDiskLeaderElectionRequestVote,
        EvVDiskLeaderElectionHeartbeat,
        EvVDiskLeaderElectionLeaderRemoved,
        EvVDiskLeaderElectionStateReport,

        EvVDiskReply = EvPut + 5 * 512,                         /// 268 634 624
        EvVSyncResult,
        EvVSyncFullResult,
        EvVSyncGuidResult,
        EvVDiskLeaderElectionHelloResult,
        EvVDiskLeaderElectionRequestVoteResult,
        EvVDiskLeaderElectionHeartbeatResult,

        // vdisk <-> controller interface,
        EvCnt = EvPut + 6 * 512,                                /// 268 635 136
        EvVGenerationChange,
        EvRegisterPDiskLoadActor,
        EvStatusUpdate,
        EvDropDonor,
        EvPutVDiskToReadOnly,

        EvCntReply = EvPut + 7 * 512,                           /// 268 635 648
        EvVGenerationChangeResult,
        EvRegisterPDiskLoadActorResult,

        // internal vdisk interface
        EvYardInit = EvPut + 8 * 512,                           /// 268 636 160
        EvLog,
        EvReadLog,
        EvChunkRead,
        EvChunkWrite,
        EvHarakiri,
        EvCheckSpace,
        EvConfigureScheduler,
        EvYardControl,
        EvCutLog,
        EvIPDiskGet,                                            /// 268 636 170
        EvSyncLogPut,
        EvSyncLogRead,
        EvSyncLogTrim,
        EvSyncLogFreeChunk,
        EvSyncLogCommitDone,
        EvSyncLogSnapshot,
        EvSyncLogReadFinished,
        EvSyncLogPutSst,
        EvChunkReserve,
        EvSkeletonBackSyncLogID,                                /// 268 636 180
        EvHullConfirmedLsn,
        EvHullChange,
        EvHullSegLoaded,
        EvHullSegmentsLoaded,
        EvHullIndexLoaded,
        EvHullFreeSlice,
        EvHullAdvanceLsn,
        EvHullCommitFinished,
        EvHullWriteHugeBlob,
        EvHullLogHugeBlob,                                      /// 268 636 190
        EvHullHugeBlobLogged,
        EvHullFreeHugeSlots,
        EvHullHugeChunkAllocated,
        EvHullHugeChunkFreed,
        EvHullHugeCommitted,
        EvHullHugeWritten,
        EvHullDelayedResult,
        EvHullCompSelected,
        EvHullReleaseSnapshot,
        EvSyncJobDone,                                          /// 268 636 200
        EvLocalSyncData,
        EvVDiskCutLog,
        EvRunRepl,
        EvRecoveredHugeBlob,
        EvDetectedPhantomBlob,
        EvAddBulkSst,
        EvReplProxyNext,
        EvSyncLogGetLastLsn,
        EvLocalStatus,
        EvLocalHandoff,                                         /// 268 636 210
        EvHandoffProxyMon,
        EvHandoffSyncLogDel,
        EvHandoffSyncLogFinished,
        EvVDiskRequestCompleted,
        EvFrontRecoveryStatus,
        EvPruneQueue,
        EvPDiskFairSchedulerWake,
        EvVDiskGuidObtained,
        EvCompactionFinished,
        EvKickEmergencyPutQueue,                                /// 268 636 220
        EvWakeupEmergencyPutQueue,
        EvTimeToUpdateStats,
        EvBulkSstsLoaded,
        EvVDiskGuidWritten,
        EvSyncerCommit,
        EvSyncerCommitDone,
        EvVDiskGuidRecovered,
        EvQueryReplToken,
        EvReplToken,
        EvReleaseReplToken,                                     /// 268 636 230
        OBSOLETE_EvQueryReplDataToken,
        OBSOLETE_EvReplDataToken,
        EvQueryReplMemToken,
        EvReplMemToken,
        EvUpdateReplMemToken,
        EvReleaseReplMemToken,
        EvSyncerCommitProxyDone,
        EvSyncerNeedFullRecovery,
        EvThroughputUpdate,
        OBSOLETE_EvThroughputAddRequest,                        /// 268 636 240
        EvSyncerLostDataRecovered,
        EvSyncerGuidFirstRunDone,
        EvSyncerFullSyncedWithPeer,
        EvSyncerRLDWakeup,
        EvSlay,
        EvCallOsiris,
        EvAnubisOsirisPut,
        EvAnubisOsirisPutResult,
        EvSyncLogDbBirthLsn,
        EvSublogLine,                                           // 268 636 250
        EvDelayedRead,
        EvFullSyncedWith,
        EvAnubisDone,
        EvTakeHullSnapshot,
        EvTakeHullSnapshotResult,
        EvAnubisQuantumDone,
        EvAnubisCandidates,
        EvAnubisVGet,
        EvChunkLock,
        EvChunkUnlock,                                         // 268 636 260
        EvWhiteboardReportResult,
        EvHttpInfoResult,
        EvReadLogContinue,
        EvLogSectorRestore,
        EvLogInitResult,
        EvAskForCutLog,
        EvDelLogoBlobDataSyncLog,
        EvPDiskFormattingFinished,
        EvRecoveryLogReplayDone,
        EvMonStreamQuery,                                       // 268 636 270
        EvMonStreamActorDeathNote,
        EvPDiskErrorStateChange,
        EvMultiLog,
        EvVMultiPutItemResult,
        EvEnrichNotYet,
        EvCommenceRepl, // for debugging purposes
        EvRecoverBlob,
        EvRecoverBlobResult,
        EvScrubAwait, // for debugging purposes
        EvScrubNotify,                                          // 268 636 280
        EvDefragQuantumResult,
        EvDefragStartQuantum,
        EvReportScrubStatus,
        EvRestoreCorruptedBlob,
        EvRestoreCorruptedBlobResult,
        EvCaptureVDiskLayout, // for debugging purposes
        EvCaptureVDiskLayoutResult,
        OBSOLETE_EvTriggerCompaction,
        OBSOLETE_EvTriggerCompactionResult,
        EvHullCompact,                                          // 268 636 290
        EvHullCompactResult,
        EvCompactVDisk,
        EvCompactVDiskResult,
        EvDefragRewritten,
        EvVPatchDyingRequest,
        EvVPatchDyingConfirm,
        EvNonrestoredCorruptedBlobNotify,
        EvHugeLockChunks,
        EvHugeStat,
        EvForwardToSkeleton,                                    // 268 636 300
        EvHugeUnlockChunks,
        EvVDiskStatRequest,
        EvGetLogoBlobRequest,
        EvChunkForget,
        EvFormatReencryptionFinish,
        EvDetectedPhantomBlobCommitted,
        EvGetLogoBlobIndexStatRequest,
        EvReadMetadata,
        EvWriteMetadata,
        EvPermitGarbageCollection,                              // 268 636 310
        EvReplInvoke,
        EvStartBalancing,
        EvReplCheckProgress,
        EvMinHugeBlobSizeUpdate,
        EvHugePreCompact,
        EvHugePreCompactResult,
        EvPDiskMetadataLoaded,
        EvBalancingSendPartsOnMain,
        EvHugeAllocateSlots,
        EvHugeAllocateSlotsResult,                              // 268 636 320
        EvHugeDropAllocatedSlots,
        EvShredPDisk,
        EvPreShredCompactVDisk,
        EvShredVDisk,
        EvMarkDirty,
        EvHullShredDefrag,
        EvHullShredDefragResult,
        EvHugeShredNotify,
        EvHugeShredNotifyResult,
        EvNotifyChunksDeleted,                                  // 268 636 330
        EvListChunks,
        EvListChunksResult,
        EvHugeQueryForbiddenChunks,
        EvHugeForbiddenChunks,
        EvContinueShred,
        EvQuerySyncToken,
        EvSyncToken,
        EvReleaseSyncToken,
        EvBSQueueResetConnection, // for test purposes
        EvYardResize,                                           // 268 636 340
        EvChangeExpectedSlotCount,
        EvPhantomFlagStorageFinishBuilder,
        EvPhantomFlagStorageGetSnapshot,
        EvPhantomFlagStorageGetSnapshotResult,
        EvSyncLogUpdateNeighbourSyncedLsn,
        EvLocalSyncFinished,
        EvFullSyncFinished,
        EvAddFullSyncSsts,
        EvAddFullSyncSstsResult,
        EvChunkReadRaw,                                         // 268 636 350
        EvChunkWriteRaw,
        EvStartCompactionFromDefrag,
        EvSyncerFullSyncFinished,
        EvPhantomFlagStorageWriteItems,
        EvPhantomFlagStorageCommitData,
        EvPhantomFlagStorageDrop,
        EvSyncerFullSyncDiskCancelled,
        EvAcquireVDiskOperationToken,
        EvVDiskOperationToken,
        EvReleaseVDiskOperationToken,
        EvStartupDataSyncDone,
        EvPhantomFlagExtractedFromChunk,
        EvSyncLogDiskOutOfSpace,
        EvRecoveryLogCutDone,
        EvFreshCompactionStarted,
        EvGetLogoBlobIndexStatResponseAck,
        EvHugeQueryStripeChunks,
        EvHugeStripeChunks,
        EvGetVDiskSpaceReportRequest,
        EvHugeSpaceStat,
        EvSyncLogSpaceStat,
        EvChunkKeeperSpaceStat,
        EvFullSyncIdle,
        EvSyncLogReserveFullSync,
        EvSyncLogWatch,
        EvSyncerTailAppend,
        EvSyncerTailAppended,
        EvSyncerTailRead,
        EvSyncerTailFragment,
        EvSyncerTailSpoolError,
        EvPeerSyncedForGeneration,

        EvYardInitResult = EvPut + 9 * 512,                     /// 268 636 672
        EvLogResult,
        EvReadLogResult,
        EvChunkReadResult,
        EvChunkWriteResult,
        EvHarakiriResult,
        EvCheckSpaceResult,
        EvConfigureSchedulerResult,
        EvYardControlResult,
        EvIPDiskGetResult,
        EvSyncLogSnapshotResult,                                /// 268 636 682
        EvLocalRecoveryDone,
        EvChunkReserveResult,
        EvLocalSyncDataResult,
        EvReadFormatResult,
        EvReplStarted,
        EvReplFinished,
        EvReplPlanFinished,
        EvReplProxyNextResult,
        EvSyncLogGetLastLsnResult,
        EvLocalStatusResult,                                    /// 268 636 692
        EvHandoffProxyMonResult,
        EvSyncGuidRecoveryDone,
        EvSlayResult,
        EvOsirisDone,
        EvSyncLogWriteDone,
        EvAnubisVGetResult,
        EvChunkLockResult,
        EvChunkUnlockResult,
        EvDelLogoBlobDataSyncLogResult,
        EvAddBulkSstResult,                                     /// 268 636 702
        EvAddBulkSstCommitted,
        EvBulkSstEssenceLoaded,
        EvCommitLogChunks,
        EvLogCommitDone,
        EvSyncLogLocalStatus,
        EvSyncLogLocalStatusResult,
        EvReplResume,
        EvReplDone,
        EvFreshAppendixCompactionDone,
        EvDeviceError,                                          /// 268 636 712
        EvHugeLockChunksResult,
        EvHugeStatResult,
        EvVDiskStatResponse,
        EvGetLogoBlobResponse,
        EvChunkForgetResult,
        EvGetLogoBlobIndexStatResponse,
        EvReadMetadataResult,
        EvWriteMetadataResult,
        EvShredPDiskResult,
        EvPreShredCompactVDiskResult,                           /// 268 636 722
        EvShredVDiskResult,
        EvYardResizeResult,
        EvCommitVDiskMetadata,
        EvCommitVDiskMetadataDone,
        EvChangeExpectedSlotCountResult,
        EvChunkReadRawResult,
        EvChunkWriteRawResult,
        EvChunkKeeperAllocate,
        EvChunkKeeperAllocateResult,
        EvChunkKeeperDiscover,                                  /// 268 636 732
        EvChunkKeeperDiscoverResult,
        EvChunkKeeperFree,
        EvChunkKeeperFreeResult,
        EvChunkKeeperGetOwnedChunks,
        EvGetSkeletonState,         // for test purposes
        EvGetSkeletonStateResult,   // for test purposes
        EvCompactionTokenRequest,
        EvCompactionTokenResult,
        EvReleaseCompactionToken,
        EvGetVDiskSpaceReportResponse,
        EvHugeSpaceStatResult,
        EvSyncLogSpaceStatResult,
        EvChunkKeeperSpaceStatResult,
        EvCompactionBidder,
        EvCompactionArbiter,
        EvSyncLogReserveFullSyncResult,
        EvSyncLogChanged,
        EvFullSyncTailCommitted,
        EvFullSyncBaselineReady,
        EvDrainFullSyncTail,
        EvCancelFullSyncJob,
        EvAdoptFullSyncTail,
        EvSyncerFullSyncQuorumReady,

        // internal proxy interface
        EvUnusedLocal1 = EvPut + 10 * 512, // Not used.    /// 268 637 184
        EvUnusedLocal2,                    // Not used.
        EvUnusedLocal3,                    // Not used.
        EvNotReadyRetryTimeout,
        EvConfigureQueryTimeout,
        EvEstablishingSessionTimeout,
        EvDeathNote,                       /// 268 637 191
        EvVDiskStateChanged,
        EvAccelerate,
        EvUnusedLocal4,                    /// 268 637 194
        EvProxyQueueState,
        EvAbortOperation,
        EvResume,
        EvTimeStats,
        EvOverseerRequest,                 // Not used
        EvOverseerLogLastLsn,              // Not used
        EvOverseerConfirm,                 // Not used
        EvLatencyReport,
        EvGroupStatReport,
        EvAccelerateGet,
        EvAcceleratePut,
        EvRequestProxyQueueState,
        EvRequestProxySessionsState,
        EvProxySessionsState,
        EvBunchOfEvents,
        EvDeadline,
        EvSetProxyDormant,

        // blobstorage controller interface
        EvControllerRegisterNode                    = 0x10031602,
        EvControllerSelectGroups                    = 0x10031606,
        EvControllerGetGroup                        = 0x10031607,
        EvControllerUpdateDiskStatus                = 0x10031608,
        EvControllerConfigRequest                   = 0x1003160a,
        EvControllerConfigResponse                  = 0x1003160b,
        EvControllerProposeGroupKey                 = 0x10031614,
        EvControllerUpdateGroupStat                 = 0x10031616,
        EvControllerNotifyGroupChange               = 0x10031617,
        EvControllerCommitGroupLatencies            = 0x10031618,
        EvControllerUpdateSelfHealInfo              = 0x10031619,
        EvControllerScrubQueryStartQuantum          = 0x1003161a,
        EvControllerScrubQuantumFinished            = 0x1003161b,
        EvControllerScrubReportQuantumInProgress    = 0x1003161c,
        EvControllerUpdateNodeDrives                = 0x1003161d,
        EvControllerGroupDecommittedNotify          = 0x1003161e,
        EvControllerGroupDecommittedResponse        = 0x1003161f,
        EvControllerGroupMetricsExchange            = 0x10031620,
        EvControllerProposeConfigRequest            = 0x10031621,
        EvControllerProposeConfigResponse           = 0x10031622,
        EvControllerConsoleCommitRequest            = 0x10031623,
        EvControllerConsoleCommitResponse           = 0x10031624,
        EvControllerValidateConfigRequest           = 0x10031625,
        EvControllerValidateConfigResponse          = 0x10031626,
        EvControllerReplaceConfigRequest            = 0x10031627,
        EvControllerReplaceConfigResponse           = 0x10031628,
        EvControllerShredRequest                    = 0x10031629,
        EvControllerShredResponse                   = 0x1003162a,
        EvControllerFetchConfigRequest              = 0x1003162b,
        EvControllerFetchConfigResponse             = 0x1003162c,
        EvControllerDistconfRequest                 = 0x1003162d,
        EvControllerDistconfResponse                = 0x1003162e,
        EvControllerUpdateSyncerState               = 0x1003162f,
        EvControllerAllocateDDiskBlockGroup         = 0x10031630,
        EvControllerAllocateDDiskBlockGroupResult   = 0x10031631,
        EvControllerDDiskInfoListTablets            = 0x10031632,
        EvControllerDDiskInfoListTabletsResult      = 0x10031633,
        EvControllerDDiskInfoGetTablet              = 0x10031634,
        EvControllerDDiskInfoGetTabletResult        = 0x10031635,
        EvControllerDDiskInfoTabletRevisionChanged  = 0x10031636,
        EvControllerSubscribeDatabaseSpace          = 0x10031637,
        EvControllerQueryBridgeStorage             = 0x10031638,
        EvControllerQueryBridgeStorageResult       = 0x10031639,
        EvControllerSetBackupCredentials             = 0x1003163a,
        EvControllerSetBackupCredentialsResult       = 0x1003163b,

        // BSC interface result section
        EvControllerNodeServiceSetUpdate            = 0x10031802,
        EvControllerSelectGroupsResult              = 0x10031806,
        EvRequestControllerInfo                     = 0x10031807,
        EvResponseControllerInfo                    = 0x10031808,
        EvControllerNodeReport                      = 0x1003180d,
        EvControllerScrubStartQuantum               = 0x1003180e,
        EvControllerUpdateSystemViews               = 0x10031815,
        EvControllerDatabaseSpaceState              = 0x10031816,

        // BlobCheckerOrchestrator <-> BSC interface
        EvBlobCheckerUpdateSettings                 = 0x10031820,
        EvBlobCheckerUpdateGroupStatus              = 0x10031821,
        EvBlobCheckerPlanCheck                      = 0x10031822,
        EvBlobCheckerDecision                       = 0x10031823,
        EvBlobCheckerUpdateGroupSet                 = 0x10031824,

        // BlobCheckerWorker <-> BlobCheckerOrchestrator interface
        EvBlobCheckerFinishQuantum                  = 0x10031825,

        // proxy - node controller interface
        EvConfigureProxy = EvPut + 13 * 512,
        EvProxyConfigurationRequest, // DEPRECATED
        EvUpdateGroupInfo,
        EvNotifyVDiskGenerationChange, // DEPRECATED

        // node controller internal messages
        EvRegisterNodeRetry = EvPut + 14 * 512,
        EvAskWardenRestartPDisk,
        EvAskWardenRestartPDiskResult,
        EvNotifyWardenPDiskRestarted,
        EvNodeWardenQueryGroupInfo,
        EvNodeWardenGroupInfo,
        EvNodeConfigPush,
        EvNodeConfigReversePush,
        EvNodeConfigUnbind,
        EvNodeConfigScatter,
        EvNodeConfigGather,
        EvNodeWardenQueryStorageConfig,
        EvNodeWardenStorageConfig,
        EvAskRestartVDisk,
        EvNodeConfigInvokeOnRoot,
        EvNodeConfigInvokeOnRootResult,
        EvNodeWardenStorageConfigConfirm,
        EvNodeWardenQueryBaseConfig,
        EvNodeWardenBaseConfig,
        EvNodeWardenDynamicConfigSubscribe,
        EvNodeWardenDynamicConfigPush,
        EvNodeWardenReadMetadata,
        EvNodeWardenReadMetadataResult,
        EvNodeWardenWriteMetadata,
        EvNodeWardenWriteMetadataResult,
        EvNodeWardenUpdateCache,
        EvNodeWardenQueryCache,
        EvNodeWardenQueryCacheResult,
        EvNodeWardenUnsubscribeFromCache,
        EvNodeWardenNotifyConfigMismatch,
        EvNodeWardenUpdateConfigFromPeer,
        EvNodeWardenNotifySyncerFinished,
        EvInterpilePut,
        EvInterpilePutResult,
        EvNodeWardenListLocalDDisks,
        EvNodeWardenListLocalDDisksResult,
        EvNodeWardenAcquireBlobDepotS3Router,
        EvNodeWardenReleaseBlobDepotS3Router,
        EvNodeConfigGetSelfHealState,
        EvNodeWardenStandbyDirty,
        EvNodeWardenRegisterBridgeProxy,
        EvNodeWardenStandbySeal,
        EvNodeWardenStandbySealed,
        EvNodeWardenBlobDepotS3RouterReady,
        EvBridgeProxyReadLayouts,
        EvNodeConfigBeat,
        EvNodeConfigBeatAck,
        EvInterpileAssimilate,
        EvInterpileAssimilateResult,

        // Other
        EvRunActor = EvPut + 15 * 512,
        EvVMockCtlRequest,
        EvVMockCtlResponse,
        EvDelayedMessageWrapper,

        // incremental huge blob keeper
        EvIncrHugeInit = EvPut + 17 * 512,
        EvIncrHugeInitResult,
        EvIncrHugeWrite,
        EvIncrHugeWriteResult,
        EvIncrHugeRead,
        EvIncrHugeReadResult,
        EvIncrHugeDelete,
        EvIncrHugeDeleteResult,
        EvIncrHugeHarakiri,
        EvIncrHugeHarakiriResult,
        EvIncrHugeCallback,
        EvIncrHugeControlDefrag,

        EvIncrHugeReadLogResult,
        EvIncrHugeScanResult,

        // Device overestimation sample transport (DDisk/PersistentBuffer -> PDisk)
        EvDeviceOverestimationSamples,

        EvVRestorePart,
        EvVRestorePartResult,
        EvMirror3dcRepairScanResult,
        EvRunMirror3dcRepair,
        EvRunMirror3dcRepairResult,

        EvVDiskLeaderElected,
        EvVDiskLeaderRemoved,
        EvVDiskLeaderQuorumChanged,
        EvVDiskLeaderVDiskConnected,
        EvVDiskLeaderVDiskDisconnected,
        EvVDiskLeaderVDiskStateChanged,
        EvVDiskLeaderPeerSend,
        EvUnusedLocal5,
        EvVDiskLeaderPeerMessage,
        EvVDiskLeaderUpdateState,
        EvVDiskLeaderPeerReset,
        EvUpdateReplTokenPriority,
        EvYieldReplToken,

        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_BLOBSTORAGE),
        "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_BLOBSTORAGE)");

    struct TExecutionRelay {
        // A reply observer owns the terminal sample while the forwarded request can still be routed by a bridge.
        std::shared_ptr<const TBridgeProxyPoolCounters> BridgeProxyPoolCounters;
    };
    static constexpr struct TCloneEventPolicy {} CloneEventPolicy{};

    struct TEvPutResult;
    struct TEvGetResult;
    struct TEvCheckIntegrityResult;
    struct TEvGetBlockResult;
    struct TEvBlockResult;
    struct TEvDiscoverResult;
    struct TEvRangeResult;
    struct TEvCollectGarbageResult;
    struct TEvStatusResult;
    struct TEvPatchResult;
    struct TEvInplacePatchResult;
    struct TEvAssimilateResult;

    struct TEvRequestCommon {
        ui32 RestartCounter = 0;
        std::shared_ptr<TExecutionRelay> ExecutionRelay;
        std::optional<ui32> ForceGroupGeneration;
        // Capture time and pool on first receipt by the logical bridge. Restarts keep both on the original event.
        TMonotonic BridgeProxyStartTime;
        std::shared_ptr<const TBridgeProxyPoolCounters> BridgeProxyPoolCounters;
        // When the bridge stops waiting for failing piles to leave data quorum. The first error held sets it, and restarts
        // keep it on the original event, so the total wait is limited.
        std::optional<TMonotonic> BridgeFailoverWaitDeadline;

        // Admission hint deciding whether the write this request performs -- the put itself, or the
        // restore a MustRestoreFirst read triggers -- is still accepted when the group is low on
        // space. It is never stored along with the blob.
        NKikimrBlobStorage::TDataKind::E DataKind = NKikimrBlobStorage::TDataKind::USER;
        // I/O generated on behalf of another proxy request must not start a new logical bridge sample.
        bool IsProxySubrequest = false;

        TEvRequestCommon() = default;

        explicit TEvRequestCommon(NKikimrBlobStorage::TDataKind::E dataKind)
            : DataKind(dataKind)
        {}

        // Clones keep the generation fence and admission hint. Each has its own restart counter and execution relay.
        TEvRequestCommon(TCloneEventPolicy, const TEvRequestCommon& origin)
            : ForceGroupGeneration(origin.ForceGroupGeneration)
            , DataKind(origin.DataKind)
            , IsProxySubrequest(origin.IsProxySubrequest)
        {}

        static TString GetRequestName(ui32 eventType) {
            switch (eventType) {
            case EvPut:
                return "Put";
            case EvGet:
                return "Get";
            case EvBlock:
                return "Block";
            case EvCollectGarbage:
                return "CollectGarbage";
            case EvDiscover:
                return "Discover";
            case EvPatch:
                return "Patch";
            case EvInplacePatch:
                return "InplacePatch";
            case EvCheckIntegrity:
                return "CheckIntegrity";
            case EvRange:
                return "Range";
            case EvStatus:
                return "Status";
            case EvAssimilate:
                return "Assimilate";
            case EvGetBlock:
                return "GetBlock";
            default:
                return "Unknown";
            }
        }
    };

    struct TEvResultCommon {
        NKikimrProto::EReplyStatus Status;
        TString ErrorReason;
        std::shared_ptr<TExecutionRelay> ExecutionRelay;
        ui32 RacingGeneration = 0;

        TEvResultCommon(NKikimrProto::EReplyStatus status)
            : Status(status)
        {}
    };

    struct TEvPut
        : TEventLocal<TEvPut, EvPut>
        , TEvRequestCommon
    {
        enum ETactic {
            TacticMaxThroughput = 0,
            TacticMinLatency,
            TacticDefault, // Default depends on the erasure type
            TacticCount // This is not a tactic, but a number of tactics. Add new tactics before this line.
        };
        static const char* TacticName(ETactic tactic) {
            switch (tactic) {
                case TacticMaxThroughput:
                    return "MaxThroughput";
                case TacticMinLatency:
                    return "MinLatency";
                case TacticDefault:
                    return "Default";
                default:
                    return "unknown";
            }
        };
        const TLogoBlobID Id;
        TRope Buffer;
        const TInstant Deadline;
        const NKikimrBlobStorage::EPutHandleClass HandleClass;
        const ETactic Tactic;
        const TWriteSource WriteSource;
        const bool IssueKeepFlag = false;
        const bool IgnoreBlock = false;
        const bool AlreadyEncrypted = false; // when set to true, no encryption is required
        const bool ReduceInterpileTraffic = false;
        const bool IsZeroEntry = false;
        const bool FailOnSlowDown = false; // when set, fail the request with ERROR/"SlowDown" instead of retrying
        mutable NLWTrace::TOrbit Orbit;
        bool WrittenBeyondBarrier = false; // preserve a warning from an earlier attempt when restarting
        std::vector<std::pair<ui64, ui32>> ExtraBlockChecks; // (TabletId, Generation) pairs
        std::optional<TMessageRelevanceWatcher> ExternalRelevanceWatcher;

        struct TParameters {
            TLogoBlobID BlobId;
            TRope Buffer;
            TInstant Deadline;
            NKikimrBlobStorage::EPutHandleClass HandleClass = NKikimrBlobStorage::TabletLog;
            ETactic Tactic = TacticDefault;
            TWriteSource WriteSource = UnknownWriteSource();
            NKikimrBlobStorage::TDataKind::E DataKind = NKikimrBlobStorage::TDataKind::USER;
            bool IssueKeepFlag = false;
            bool IgnoreBlock = false;
            bool AlreadyEncrypted = false;
            bool ReduceInterpileTraffic = false;
            bool IsZeroEntry = false;
            bool FailOnSlowDown = false;
            std::optional<TMessageRelevanceWatcher> ExternalRelevanceWatcher = std::nullopt;
        };

        // reduceInterpileTraffic overrides the copied value; every other field is taken from origin,
        // so a new field of TEvPut cannot be silently lost by a caller that only needs to flip this
        // one flag.
        TEvPut(TCloneEventPolicy, const TEvPut& origin, std::optional<bool> reduceInterpileTraffic = std::nullopt)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , Id(origin.Id)
            , Buffer(origin.Buffer)
            , Deadline(origin.Deadline)
            , HandleClass(origin.HandleClass)
            , Tactic(origin.Tactic)
            , WriteSource(origin.WriteSource)
            , IssueKeepFlag(origin.IssueKeepFlag)
            , IgnoreBlock(origin.IgnoreBlock)
            , AlreadyEncrypted(origin.AlreadyEncrypted)
            , ReduceInterpileTraffic(reduceInterpileTraffic.value_or(origin.ReduceInterpileTraffic))
            , IsZeroEntry(origin.IsZeroEntry)
            , FailOnSlowDown(origin.FailOnSlowDown)
            , WrittenBeyondBarrier(origin.WrittenBeyondBarrier)
            , ExtraBlockChecks(origin.ExtraBlockChecks)
            , ExternalRelevanceWatcher(origin.ExternalRelevanceWatcher)
        {}

        TEvPut(TParameters parameters)
            : TEvRequestCommon(parameters.DataKind)
            , Id(parameters.BlobId)
            , Buffer(std::move(parameters.Buffer))
            , Deadline(parameters.Deadline)
            , HandleClass(parameters.HandleClass)
            , Tactic(parameters.Tactic)
            , WriteSource(parameters.WriteSource)
            , IssueKeepFlag(parameters.IssueKeepFlag)
            , IgnoreBlock(parameters.IgnoreBlock)
            , AlreadyEncrypted(parameters.AlreadyEncrypted)
            , ReduceInterpileTraffic(parameters.ReduceInterpileTraffic)
            , IsZeroEntry(parameters.IsZeroEntry)
            , FailOnSlowDown(parameters.FailOnSlowDown)
            , ExternalRelevanceWatcher(std::move(parameters.ExternalRelevanceWatcher))
        {
            Y_ABORT_UNLESS(Id, "EvPut invalid: LogoBlobId must have non-zero tablet field, id# %s", Id.ToString().c_str());
            Y_ABORT_UNLESS(Buffer.size() < (40 * 1024 * 1024),
                   "EvPut invalid: LogoBlobId# %s buffer.Size# %zu",
                   Id.ToString().data(), Buffer.size());
            Y_ABORT_UNLESS(Buffer.size() == Id.BlobSize(),
                   "EvPut invalid: LogoBlobId# %s buffer.Size# %zu",
                   Id.ToString().data(), Buffer.size());
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&Id, sizeof(Id));
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(Buffer.GetContiguousSpan().Data(), Buffer.size());
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&Deadline, sizeof(Deadline));
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&HandleClass, sizeof(HandleClass));
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&Tactic, sizeof(Tactic));
        }

        TEvPut(TLogoBlobID id, TRope&& buffer, TInstant deadline,
               NKikimrBlobStorage::EPutHandleClass handleClass = NKikimrBlobStorage::TabletLog,
               ETactic tactic = TacticDefault, bool issueKeepFlag = false, bool ignoreBlock = false,
               bool alreadyEncrypted = false, bool reduceInterpileTraffic = false)
            : TEvPut{{
                .BlobId = id,
                .Buffer = std::move(buffer),
                .Deadline = deadline,
                .HandleClass = handleClass,
                .Tactic = tactic,
                .IssueKeepFlag = issueKeepFlag,
                .IgnoreBlock = ignoreBlock,
                .AlreadyEncrypted = alreadyEncrypted,
                .ReduceInterpileTraffic = reduceInterpileTraffic,
            }}
        {}

        TEvPut(const TLogoBlobID &id, const TString &buffer, TInstant deadline,
               NKikimrBlobStorage::EPutHandleClass handleClass = NKikimrBlobStorage::TabletLog,
               ETactic tactic = TacticDefault, bool issueKeepFlag = false)
            : TEvPut(id, TRope(buffer), deadline, handleClass, tactic, issueKeepFlag)
        {}

        TEvPut(const TLogoBlobID &id, const TSharedData &buffer, TInstant deadline,
               NKikimrBlobStorage::EPutHandleClass handleClass = NKikimrBlobStorage::TabletLog,
               ETactic tactic = TacticDefault, bool issueKeepFlag = false)
            : TEvPut(id, TRope(buffer), deadline, handleClass, tactic, issueKeepFlag)
        {}

        TString Print(bool isFull) const {
            TStringStream str;
            str << "TEvPut {Id# " << Id.ToString();
            str << " Size# " << Buffer.GetSize();
            if (isFull) {
                str << " Buffer# " << Buffer.ExtractUnderlyingContainerOrCopy<TString>().Quote();
            }
            str << " Deadline# " << Deadline.MilliSeconds();
            str << " HandleClass# " << HandleClass;
            str << " Tactic# " << TacticName(Tactic);
            if (DataKind != NKikimrBlobStorage::TDataKind::USER) {
                str << " DataKind# " << NKikimrBlobStorage::TDataKind::E_Name(DataKind);
            }
            if (IssueKeepFlag) {
                str << " IssueKeepFlag# " << IssueKeepFlag;
            }
            if (IgnoreBlock) {
                str << " IgnoreBlock# " << IgnoreBlock;
            }
            if (AlreadyEncrypted) {
                str << " AlreadyEncrypted# " << AlreadyEncrypted;
            }
            if (ReduceInterpileTraffic) {
                str << " ReduceInterpileTraffic# " << ReduceInterpileTraffic;
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this) + Buffer.GetSize();
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvPutResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvPutResult
        : TEventLocal<TEvPutResult, EvPutResult>
        , TEvResultCommon
    {
        const TLogoBlobID Id;
        const TStorageStatusFlags StatusFlags;
        const ui32 GroupId;
        const float ApproximateFreeSpaceShare; // 0.f has special meaning 'data could not be obtained'
        bool WrittenBeyondBarrier = false; // was this blob written beyond the barrier?
        mutable NLWTrace::TOrbit Orbit;
        const TString StorageId;

        TEvPutResult(NKikimrProto::EReplyStatus status, const TLogoBlobID &id, const TStorageStatusFlags statusFlags,
                TGroupId groupId, float approximateFreeSpaceShare, const TString& storageId = Default<TString>())
            : TEvResultCommon(status)
            , Id(id)
            , StatusFlags(statusFlags)
            , GroupId(groupId.GetRawId())
            , ApproximateFreeSpaceShare(approximateFreeSpaceShare)
            , StorageId(storageId)
        {}

        TEvPutResult(NKikimrProto::EReplyStatus status, const TLogoBlobID &id, const TStorageStatusFlags statusFlags,
                ui32 groupId, float approximateFreeSpaceShare, const TString& storageId = Default<TString>())
            : TEvResultCommon(status)
            , Id(id)
            , StatusFlags(statusFlags)
            , GroupId(groupId)
            , ApproximateFreeSpaceShare(approximateFreeSpaceShare)
            , StorageId(storageId)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvPutResult {Id# " << Id.ToString();
            str << " Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " StatusFlags# " << StatusFlags;
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << " ApproximateFreeSpaceShare# " << ApproximateFreeSpaceShare;
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvGet
        : TEventLocal<TEvGet, EvGet>
        , TEvRequestCommon
    {
        struct TQuery {
            TLogoBlobID Id;
            ui32 Shift;
            ui32 Size;

            TQuery()
                : Shift(0)
                , Size(0)
            {}

            void Set(const TLogoBlobID &id, ui32 sh = 0, ui32 sz = 0) {
                Id = id;
                Shift = sh;
                Size = sz;

                Y_ABORT_UNLESS(id.BlobSize() > 0, "Please, don't read/write 0-byte blobs!");
                Y_ABORT_UNLESS(sh < id.BlobSize(),
                    "Please, don't read behind the end of the blob! BlobSize# %" PRIu32 " sh# %" PRIu32,
                    (ui32)id.BlobSize(), (ui32)sh);
                Y_ABORT_UNLESS(TErasureType::IsCrcModeValid(id.CrcMode()),
                        "Please, set correct CrcMode for query, CrcMode# %" PRIu32, id.CrcMode());
            }

            TString ToString() const {
                TStringStream str;
                str << "TQuery {Id# " << Id.ToString();
                str << " Shift# " << Shift;
                str << " Size# " << Size;
                str << "}";
                return str.Str();
            }
        };

        static ui64 CountRequestBytes(TConstArrayRef<TQuery> queries) {
            ui64 bytes = 0;
            for (const auto& query : queries) {
                bytes += query.Size ? query.Size : Max<i32>(0, query.Id.BlobSize() - query.Shift);
            }
            return bytes;
        }

        // todo: replace with queue-like thing
        const ui32 QuerySize;
        TArrayHolder<TQuery> Queries;
        TInstant Deadline;
        bool MustRestoreFirst;
        NKikimrBlobStorage::EGetHandleClass GetHandleClass;
        mutable NLWTrace::TOrbit Orbit;
        ui64 TabletId = 0; // set to non-zero tablet id to get the blocked generation
        bool AcquireBlockedGeneration = false; // get the blocked generation along with the blobs
        bool IsIndexOnly;
        bool VerifyKeepFlags = false; // read replica votes for a bridge repair without restoring payload
        bool IsVerboseNoDataEnabled; // Debug use only
        bool IsInternal = false; // set to true if generated by ds proxy
        bool CollectDebugInfo = false; // collect query debug info and return in response
        bool ReportDetailedPartMap = false;
        // Checks whether the blobs were never written completely. With ForceGroupGeneration, it is about the parts the disks of
        // the group have. Without it, all the copies of the blobs count: the ones in other piles of the bridged group, or in the
        // BlobDepot of the group being recommissioned.
        bool PhantomCheck = false;
        // Valid only with PhantomCheck. A VDisk from this set (a bit for each order number) can still apply a delayed write, so
        // the absence of a part on it proves nothing.
        ui64 PhantomCheckUnfencedDisks = 0;
        // Replication requests complete physical parts (explicit part IDs, zero shift and size).
        // Exclude this group order number in ForceGroupGeneration. Unavailable parts return ERROR.
        std::optional<ui32> ReplicationTarget;
        std::shared_ptr<const TReplicationQueues> ReplicationQueues;
        bool Decommission = false; // is it generated by decommission actor and should be handled by the underlying proxy?
        bool DoNotReportIndexRestoreGetMissingBlobs = false;

        struct TTabletData {
            TTabletData() = default;
            TTabletData(ui64 id, ui32 generation) : Id(id), Generation(generation) {}

            ui64 Id = 0;            // tablet id
            ui32 Generation = 0;    // tablet generation
        };

        struct TForceBlockTabletData : TTabletData { using TTabletData::TTabletData; };
        struct TReaderTabletData : TTabletData { using TTabletData::TTabletData; };

        std::optional<TReaderTabletData> ReaderTabletData;
        std::optional<TForceBlockTabletData> ForceBlockTabletData;

        TEvGet(TCloneEventPolicy, const TEvGet& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , QuerySize(origin.QuerySize)
            , Queries(new TQuery[QuerySize])
            , Deadline(origin.Deadline)
            , MustRestoreFirst(origin.MustRestoreFirst)
            , GetHandleClass(origin.GetHandleClass)
            , TabletId(origin.TabletId)
            , AcquireBlockedGeneration(origin.AcquireBlockedGeneration)
            , IsIndexOnly(origin.IsIndexOnly)
            , VerifyKeepFlags(origin.VerifyKeepFlags)
            , IsVerboseNoDataEnabled(origin.IsVerboseNoDataEnabled)
            , IsInternal(origin.IsInternal)
            , CollectDebugInfo(origin.CollectDebugInfo)
            , ReportDetailedPartMap(origin.ReportDetailedPartMap)
            , PhantomCheck(origin.PhantomCheck)
            , PhantomCheckUnfencedDisks(origin.PhantomCheckUnfencedDisks)
            , ReplicationTarget(origin.ReplicationTarget)
            , ReplicationQueues(origin.ReplicationQueues)
            , Decommission(origin.Decommission)
            , DoNotReportIndexRestoreGetMissingBlobs(origin.DoNotReportIndexRestoreGetMissingBlobs)
            , ReaderTabletData(origin.ReaderTabletData)
            , ForceBlockTabletData(origin.ForceBlockTabletData)
        {
            std::copy(&origin.Queries[0], &origin.Queries[QuerySize], &Queries[0]);
        }

        TEvGet(TArrayHolder<TQuery> &q, ui32 sz, TInstant deadline, NKikimrBlobStorage::EGetHandleClass getHandleClass,
                bool mustRestoreFirst = false, bool isIndexOnly = false, std::optional<TForceBlockTabletData> forceBlockTabletData = {},
                bool isInternal = false, bool isVerboseNoDataEnabled = false, bool collectDebugInfo = false,
                bool reportDetailedPartMap = false)
            : QuerySize(sz)
            , Queries(q.Release())
            , Deadline(deadline)
            , MustRestoreFirst(mustRestoreFirst)
            , GetHandleClass(getHandleClass)
            , IsIndexOnly(isIndexOnly)
            , IsVerboseNoDataEnabled(isVerboseNoDataEnabled)
            , IsInternal(isInternal)
            , CollectDebugInfo(collectDebugInfo)
            , ReportDetailedPartMap(reportDetailedPartMap)
            , ForceBlockTabletData(forceBlockTabletData)
        {
            Y_ABORT_UNLESS(QuerySize > 0, "can't execute empty get queries");
            VerifySameTabletId();
        }

        TEvGet(const TLogoBlobID &id, ui32 shift, ui32 size, TInstant deadline,
                NKikimrBlobStorage::EGetHandleClass getHandleClass,
                bool mustRestoreFirst = false, bool isIndexOnly = false,
                std::optional<TForceBlockTabletData> forceBlockTabletData = {})
            : QuerySize(1)
            , Queries(new TQuery[1])
            , Deadline(deadline)
            , MustRestoreFirst(mustRestoreFirst)
            , GetHandleClass(getHandleClass)
            , IsIndexOnly(isIndexOnly)
            , IsVerboseNoDataEnabled(false)
            , ForceBlockTabletData(forceBlockTabletData)
        {
            Queries[0].Id = id;
            Queries[0].Shift = shift;
            Queries[0].Size = size;
            Y_ABORT_UNLESS(id.BlobSize() > 0, "Please, don't read/write 0-byte blobs!");
            Y_ABORT_UNLESS(shift < id.BlobSize(),
                    "Please, don't read behind the end of the blob! Id# %s BlobSize# %" PRIu32 " shift# %" PRIu32,
                    id.ToString().c_str(), (ui32)id.BlobSize(), (ui32)shift);
        }

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvGet {MustRestoreFirst# " << (MustRestoreFirst ? "true" : "false");
            if (DataKind != NKikimrBlobStorage::TDataKind::USER) {
                str << " DataKind# " << NKikimrBlobStorage::TDataKind::E_Name(DataKind);
            }
            str << " GetHandleClass# " << NKikimrBlobStorage::EGetHandleClass_Name(GetHandleClass);
            str << " IsVerboseNoDataEnabled# " << (IsVerboseNoDataEnabled ? "true" : "false");
            str << " Deadline# " << Deadline.MilliSeconds();
            if (ReplicationTarget) {
                str << " ReplicationTarget# " << *ReplicationTarget;
            }
            str << " QuerySize# " << QuerySize;
            for (ui32 i = 0; i < QuerySize; ++i) {
                TQuery &query = Queries[i];
                str << " {Id# " << query.Id.ToString();
                if (query.Shift) {
                    str << " Shift# " << query.Shift;
                }
                if (query.Size) {
                    str << " Size# " << query.Size;
                }
                str << "}";
            }
            if (ForceBlockTabletData) {
                str << " ForceBlockTabletId# : " << ForceBlockTabletData->Id;
                str << " ForceBlockTabletGeneration# : " << ForceBlockTabletData->Generation;
            }
            if (ReaderTabletData) {
                str << " ReaderTabletId# " << ReaderTabletData->Id;
                str << " ReaderTabletGeneration# " << ReaderTabletData->Generation;
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this) + QuerySize * sizeof(TQuery);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvGetResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);

    private:
        void VerifySameTabletId() const {
            for (ui32 i = 1; i < QuerySize; ++i) {
                Y_ABORT_UNLESS(Queries[i].Id.TabletID() == Queries[0].Id.TabletID(),
                        "Trying to request blobs for different tablets in one request: %" PRIu64 ", %" PRIu64,
                        Queries[0].Id.TabletID(), Queries[i].Id.TabletID());
            }
        }
    };

    struct TEvGetResult
        : TEventLocal<TEvGetResult, EvGetResult>
        , TEvResultCommon
    {
        struct TPartMapItem {
            ui32 DiskOrderNumber;
            ui32 PartIdRequested;
            ui32 RequestIndex;
            ui32 ResponseIndex;
            TVector<std::pair<ui32, NKikimrProto::EReplyStatus>> Status;
        };
        struct TResponse {
            NKikimrProto::EReplyStatus Status;

            TLogoBlobID Id;
            ui32 Shift;
            ui32 RequestedSize;
            TRope Buffer;
            TVector<TPartMapItem> PartMap;
            // GC metadata reported by the replicas contributing to this response. DoNotKeep overrides Keep.
            // Both false means no flag was reported. A retained index record can report a flag even on NODATA.
            bool Keep = false;
            bool DoNotKeep = false;
            std::optional<bool> LooksLikePhantom; // filled only when PhantomCheck is true

            void MergeKeepFlags(bool keep, bool doNotKeep) {
                DoNotKeep |= doNotKeep;
                Keep = (Keep || keep) && !DoNotKeep;
            }

            TResponse()
                : Status(NKikimrProto::UNKNOWN)
                , Shift(0)
                , RequestedSize(0)
            {}
        };

        // todo: replace with queue-like thing
        ui32 ResponseSz;
        TArrayHolder<TResponse> Responses;
        const ui32 GroupId;
        ui32 BlockedGeneration = 0; // valid only for requests with non-zero TabletId and true AcquireBlockedGeneration.
        std::shared_ptr<NRepl::TProxyStat> ReplicationStat;
        TString DebugInfo;
        mutable NLWTrace::TOrbit Orbit;

        // to measure blobstorage->client hop
        TInstant Sent;

        TEvGetResult(NKikimrProto::EReplyStatus status, ui32 sz, TGroupId groupId)
            : TEvResultCommon(status)
            , ResponseSz(sz)
            , Responses(sz == 0 ? nullptr : new TResponse[sz])
            , GroupId(groupId.GetRawId())
        {}

        TEvGetResult(NKikimrProto::EReplyStatus status, ui32 sz, ui32 groupId)
            : TEvResultCommon(status)
            , ResponseSz(sz)
            , Responses(sz == 0 ? nullptr : new TResponse[sz])
            , GroupId(groupId)
        {}

        TEvGetResult(NKikimrProto::EReplyStatus status, ui32 sz, TArrayHolder<TResponse> responses, TGroupId groupId)
            : TEvResultCommon(status)
            , ResponseSz(sz)
            , Responses(std::move(responses))
            , GroupId(groupId.GetRawId())
        {}

        TString Print(bool isFull) const {
            TStringStream str;
            str << "TEvGetResult {Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " ResponseSz# " << ResponseSz;
            for (ui32 i = 0; i < ResponseSz; ++i) {
                TResponse &response = Responses[i];
                str << " {" << response.Id.ToString();
                str << " " << NKikimrProto::EReplyStatus_Name(response.Status).data();
                if (response.Keep) {
                    str << " Keep";
                }
                if (response.DoNotKeep) {
                    str << " DoNotKeep";
                }
                if (response.Shift) {
                    str << " Shift# " << response.Shift;
                }
                str << " Size# " << response.Buffer.size();
                if (response.RequestedSize) {
                    str << " RequestedSize# " << response.RequestedSize;
                }
                if (isFull) {
                    str << " Buffer# " << response.Buffer.ConvertToString().Quote();
                }
                str << "}";
                if (ErrorReason.size()) {
                    str << " ErrorReason# \"" << ErrorReason << "\"";
                }
            }
            if (BlockedGeneration) {
                str << " BlockedGeneration# " << BlockedGeneration;
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui64 PayloadSizeBytes() const {
            ui64 size = 0;
            for (ui32 i = 0; i < ResponseSz; ++i) {
                size += Responses[i].Buffer.size();
            }
            return size;
        }
    };

    struct TEvCheckIntegrity
        : TEventLocal<TEvCheckIntegrity, EvCheckIntegrity>
        , TEvRequestCommon
    {
        TLogoBlobID Id;
        TInstant Deadline;
        NKikimrBlobStorage::EGetHandleClass GetHandleClass;
        bool SingleLine;    // Print DataInfo in single line
        bool OmitDataInfoUnlessError;

        TEvCheckIntegrity(TCloneEventPolicy, const TEvCheckIntegrity& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , Id(origin.Id)
            , Deadline(origin.Deadline)
            , GetHandleClass(origin.GetHandleClass)
            , SingleLine(origin.SingleLine)
            , OmitDataInfoUnlessError(origin.OmitDataInfoUnlessError)
        {}

        TEvCheckIntegrity(
                const TLogoBlobID& id,
                TInstant deadline,
                NKikimrBlobStorage::EGetHandleClass getHandleClass,
                bool singleLine = false,
                bool omitDataInfoUnlessError = false)
            : Id(id)
            , Deadline(deadline)
            , GetHandleClass(getHandleClass)
            , SingleLine(singleLine)
            , OmitDataInfoUnlessError(omitDataInfoUnlessError)
        {}

        TString Print(bool /*isFull*/) const {
            TStringStream str;
            str << "TEvCheckIntegrity {"
                << " Id# " << Id
                << " Deadline# " << Deadline
                << " GetHandleClass# " << NKikimrBlobStorage::EGetHandleClass_Name(GetHandleClass)
                << " }";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvCheckIntegrityResult> MakeErrorResponse(
            NKikimrProto::EReplyStatus status, const TString& errorReason, TGroupId groupId);
    };

    struct TEvCheckIntegrityResult
        : TEventLocal<TEvCheckIntegrityResult, EvCheckIntegrityResult>
        , TEvResultCommon
    {
        TLogoBlobID Id;

        // Status=OK - we were able to check the integrity
        // any other status - some problem prevents the check, ErrorReason contains detailed info
        // for example if the group is disintegrated, the status is ERROR

        enum EPlacementStatus {
            PS_OK = 1,                      // blob parts are placed according to fail model
            PS_REPLICATION_IN_PROGRESS = 2, // there are missing parts but status may become OK after replication
            PS_UNKNOWN = 3,                 // status is unknown because of missing disks or network problems
            PS_BLOB_IS_RECOVERABLE = 4,     // blob parts are definitely placed incorrectly or there are missing parts but blob may be recovered
            PS_BLOB_IS_LOST = 5,            // blob is lost/unrecoverable
        };

        static TString PlacementStatusToString(EPlacementStatus status) {
            switch (status) {
                case PS_OK:
                    return "PS_OK";
                case PS_REPLICATION_IN_PROGRESS:
                    return "PS_REPLICATION_IN_PROGRESS";
                case PS_UNKNOWN:
                    return "PS_UNKNOWN";
                case PS_BLOB_IS_RECOVERABLE:
                    return "PS_BLOB_IS_RECOVERABLE";
                case PS_BLOB_IS_LOST:
                    return "PS_BLOB_IS_LOST";
                default:
                    return "BAD_PLACEMENT_STATUS";
            }
        }

        enum EDataStatus {
            DS_OK = 1,      // all data parts contain valid data
            DS_UNKNOWN = 2, // status is unknown because of missing disks or network problems
            DS_ERROR = 3,   // some parts definitely contain invalid data
        };

        static TString DataStatusToString(EDataStatus status) {
            switch (status) {
                case DS_OK:
                    return "DS_OK";
                case DS_UNKNOWN:
                    return "DS_UNKNOWN";
                case DS_ERROR:
                    return "DS_ERROR";
                default:
                    return "BAD_DATA_STATUS";
            }
        }

        TBlobStorageGroupType::EErasureSpecies Erasure = TBlobStorageGroupType::ErasureNone;
        EPlacementStatus PlacementStatus = PS_OK;
        EDataStatus DataStatus = DS_OK;
        TString DataInfo; // textual info about checks in blob data

        std::shared_ptr<TExecutionRelay> ExecutionRelay;

        TEvCheckIntegrityResult(NKikimrProto::EReplyStatus status)
            : TEvResultCommon(status)
        {}

        TString Print(bool /*isFull*/) const {
            TStringStream str;
            str << "TEvCheckIntegrityResult {"
                << " Id# " << Id
                << " Status# " << NKikimrProto::EReplyStatus_Name(Status)
                << " ErrorReason# " << ErrorReason
                << " Erasure# " << TBlobStorageGroupType::ErasureSpeciesName(Erasure)
                << " PlacementStatus# " << PlacementStatusToString(PlacementStatus)
                << " DataStatus# " << DataStatusToString(DataStatus)
                << " DataInfo# " << DataInfo
                << " }";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvGetBlock
        : TEventLocal<TEvGetBlock, EvGetBlock>
        , TEvRequestCommon
    {
        const ui64 TabletId;
        const TInstant Deadline;
        // nonzero when the tablet confirms its leadership for a lease this long, counted from the moment the request was
        // made; a bridged group may then confirm it within the local pile (see NBridge::MaxLocalLease)
        TDuration LeaderLeaseDuration;

        TEvGetBlock(TCloneEventPolicy, const TEvGetBlock& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , TabletId(origin.TabletId)
            , Deadline(origin.Deadline)
            , LeaderLeaseDuration(origin.LeaderLeaseDuration)
        {}

        TEvGetBlock(ui64 tabletId, TInstant deadline, TDuration leaderLeaseDuration = {})
            : TabletId(tabletId)
            , Deadline(deadline)
            , LeaderLeaseDuration(leaderLeaseDuration)
        {}

        TString Print(bool /*isFull*/) const {
            TStringStream str;
            str << "TEvGetBlock {TabletId# " << TabletId
                << " Deadline# " << Deadline
                << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvGetBlockResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvGetBlockResult
        : TEventLocal<TEvGetBlockResult, EvGetBlockResult>
        , TEvResultCommon
    {
        ui64 TabletId;
        ui32 BlockedGeneration;

        TEvGetBlockResult(NKikimrProto::EReplyStatus status, ui64 tabletId, ui32 blockedGeneration)
            : TEvResultCommon(status)
            , TabletId(tabletId)
            , BlockedGeneration(blockedGeneration)
        {}

        TString Print(bool /*isFull*/) const {
            TStringStream str;
            str << "TEvGetBlockResult {Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " TabletId# " << TabletId << " BlockedGeneration# " << BlockedGeneration;
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvBlock
        : TEventLocal<TEvBlock, EvBlock>
        , TEvRequestCommon
    {
        const ui64 TabletId;
        const ui32 Generation;
        const TInstant Deadline;
        const ui64 IssuerGuid = RandomNumber<ui64>() | 1;
        const TWriteSource WriteSource;
        const std::optional<ui32> Version;
        bool IsMonitored = true;
        bool IsIdempotent = false;

        TEvBlock(TCloneEventPolicy, const TEvBlock& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , TabletId(origin.TabletId)
            , Generation(origin.Generation)
            , Deadline(origin.Deadline)
            , IssuerGuid(origin.IssuerGuid)
            , WriteSource(origin.WriteSource)
            , Version(origin.Version)
            , IsMonitored(origin.IsMonitored)
            , IsIdempotent(origin.IsIdempotent)
        {}

        TEvBlock(ui64 tabletId, ui32 generation, TInstant deadline,
                TWriteSource writeSource = UnknownWriteSource(), std::optional<ui32> version = std::nullopt)
            : TabletId(tabletId)
            , Generation(generation)
            , Deadline(deadline)
            , WriteSource(writeSource)
            , Version(version)
        {}

        TEvBlock(ui64 tabletId, ui32 generation, TInstant deadline, ui64 issuerGuid,
                TWriteSource writeSource = UnknownWriteSource(), std::optional<ui32> version = std::nullopt)
            : TabletId(tabletId)
            , Generation(generation)
            , Deadline(deadline)
            , IssuerGuid(issuerGuid)
            , WriteSource(writeSource)
            , Version(version)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvBlock {TabletId# " << TabletId
                << " Generation# " << Generation;
            if (Version) {
                str << " Version# " << *Version;
            }
            str << " Deadline# " << Deadline.MilliSeconds()
                << " IsMonitored# " << IsMonitored
                << " IsIdempotent# " << IsIdempotent
                << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvBlockResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvBlockResult
        : TEventLocal<TEvBlockResult, EvBlockResult>
        , TEvResultCommon
    {
        bool IsTabletStorageInfoVersionObsolete = false;
        ui32 ActualGeneration = 0;

        TEvBlockResult(NKikimrProto::EReplyStatus status,
                bool isTabletStorageInfoVersionObsolete = false, ui32 actualGeneration = 0)
            : TEvResultCommon(status)
            , IsTabletStorageInfoVersionObsolete(isTabletStorageInfoVersionObsolete)
            , ActualGeneration(actualGeneration)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvBlockResult {Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " IsTabletStorageInfoVersionObsolete# " << IsTabletStorageInfoVersionObsolete;
            str << " ActualGeneration# " << ActualGeneration;
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvPatch
        : TEventLocal<TEvPatch, EvPatch>
        , TEvRequestCommon
    {
    private:
        static constexpr ui32 BaseDomainsCount = 8;
        static constexpr ui32 MaxStepsForFindingId = 128;

    public:
        struct TDiff {
            TRcBuf Buffer;
            ui32 Offset;

            TDiff()
                : Offset(0)
            {
            }

            void Set(const TString &buffer, ui32 offset) {
                Buffer = TRcBuf(buffer);
                Offset = offset;
                Y_VERIFY_S(buffer.size(), "EvPatchDiff invalid: Diff size must be non-zero");
            }

            void Set(const TRcBuf &buffer, ui32 offset) {
                Buffer = buffer;
                Offset = offset;
                Y_VERIFY_S(buffer.Size(), "EvPatchDiff invalid: Diff size must be non-zero");
            }

            template <typename TOStream>
            void Output(TOStream &os) const {
                os << "TDiff {Offset# " << Offset << " Size# " << Buffer.Size() << '}';
            }

            TString ToString() const {
                TStringBuilder str;
                Output(str);
                return str;
            }
        };

        const ui32 OriginalGroupId;
        const TLogoBlobID OriginalId;
        const TLogoBlobID PatchedId;
        const ui32 MaskForCookieBruteForcing = 0;

        TArrayHolder<TDiff> Diffs;
        const ui64 DiffCount;
        const TInstant Deadline;
        mutable NLWTrace::TOrbit Orbit;

        TEvPatch(TCloneEventPolicy, const TEvPatch& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , OriginalGroupId(origin.OriginalGroupId)
            , OriginalId(origin.OriginalId)
            , PatchedId(origin.PatchedId)
            , MaskForCookieBruteForcing(origin.MaskForCookieBruteForcing)
            , Diffs(new TDiff[origin.DiffCount])
            , DiffCount(origin.DiffCount)
            , Deadline(origin.Deadline)
        {
            std::copy(&origin.Diffs[0], &origin.Diffs[DiffCount], &Diffs[0]);
        }

        TEvPatch(ui32 originalGroupId, const TLogoBlobID &originalId, const TLogoBlobID &patchedId,
                ui32 maskForCookieBruteForcing, TArrayHolder<TDiff> &&diffs, ui64 diffCount, TInstant deadline)
            : OriginalGroupId(originalGroupId)
            , OriginalId(originalId)
            , PatchedId(patchedId)
            , MaskForCookieBruteForcing(maskForCookieBruteForcing)
            , Diffs(std::move(diffs))
            , DiffCount(diffCount)
            , Deadline(deadline)
        {
            CheckContructorArgs(originalId, patchedId, Diffs, DiffCount);
        }

        static void CheckContructorArgs(const TLogoBlobID &originalId, const TLogoBlobID &patchedId,
                const TArrayHolder<TDiff> &diffs, ui64 diffCount)
        {
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&originalId, sizeof(originalId));
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&patchedId, sizeof(patchedId));
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(diffs.Get(), sizeof(*diffs.Get()) * diffCount);

            Y_VERIFY_S(originalId, "EvPatch invalid: original LogoBlobId must have non-zero tablet field,"
                    << " OriginalId# " << originalId);
            Y_VERIFY_S(patchedId, "EvPatch invalid: patched LogoBlobId must have non-zero tablet field,"
                    << " PatchedId# " << patchedId);
            Y_VERIFY_S(originalId != patchedId, "EvPatch invalid: OriginalId and PatchedId mustn't be equal"
                    << " OriginalId# " << originalId
                    << " PatchedId# " << patchedId);
            Y_VERIFY_S(patchedId.BlobSize(),
                    "EvPatch invalid: LogoBlobId must have non-zero size field,"
                    << " OriginalId# " << originalId
                    << " PatchedId# " << patchedId);
            Y_VERIFY_S(originalId.BlobSize() == patchedId.BlobSize(),
                    "EvPatch invalid: original and patched size must be equal,"
                    << " OriginalId# " << originalId
                    << " PatchedId# " << patchedId);

            for (ui32 idx = 0; idx < diffCount; ++idx) {
                REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(diffs[idx].Buffer.Data(), diffs[idx].Buffer.size());

                if (idx) {
                    Y_VERIFY_S(diffs[idx - 1].Offset + diffs[idx - 1].Buffer.Size() <= diffs[idx].Offset,
                            "EvPatch invalid: Diffs must not overlap,"
                            << " [" << idx - 1 << "].Offset# " << diffs[idx - 1].Offset
                            << " [" << idx - 1 << "].Size# " << diffs[idx - 1].Buffer.Size()
                            << " [" << idx << "].Offset# " << diffs[idx].Offset
                            << " [" << idx << "].Size# " << diffs[idx].Buffer.Size());
                }
                Y_VERIFY_S(diffs[idx].Offset + diffs[idx].Buffer.Size() <= originalId.BlobSize(),
                        "EvPatch invalid: Blob size bound was overflow by diff,"
                        << " [" << idx << "].Offset# " << diffs[idx].Offset
                        << " [" << idx << "].Size# " << diffs[idx].Buffer.Size()
                        << " [" << idx << "].EndIdx# " << diffs[idx].Offset + diffs[idx].Buffer.Size()
                        << " BlobSize# " << originalId.BlobSize());
                Y_VERIFY_S(diffs[idx].Buffer.Size(),
                        "EvPatch invalid: Diff size must be non-zero,"
                        << " [" << idx << "].Size# " << diffs[idx].Buffer.Size());
            }
        }

        static ui8 BlobPlacementKind(const TLogoBlobID &blob) {
            return blob.Hash() % BaseDomainsCount;
        }

        static bool GetBlobIdWithSamePlacement(const TLogoBlobID &originalId, TLogoBlobID *patchedId,
                ui32 bitsForBruteForce, ui32 originalGroupId, ui32 currentGroupId)
        {
            if (originalGroupId != currentGroupId) {
                return false;
            }

            ui32 expectedValue = originalId.Hash() % BaseDomainsCount;
            Y_ABORT_UNLESS(patchedId);
            if (patchedId->Hash() % BaseDomainsCount == expectedValue) {
                return true;
            }

            Y_ABORT_UNLESS(bitsForBruteForce <= TLogoBlobID::MaxCookie);
            ui32 baseCookie = ~bitsForBruteForce & patchedId->Cookie();
            ui32 extraCookie = TLogoBlobID::MaxCookie + 1;
            ui32 steps = 0;
            do {
                extraCookie = (extraCookie - 1) & bitsForBruteForce;
                ui32 cookie = baseCookie | (extraCookie ^ bitsForBruteForce);
                steps++;

                TLogoBlobID id(patchedId->TabletID(), patchedId->Generation(), patchedId->Step(), patchedId->Channel(),
                        patchedId->BlobSize(), cookie, 0, patchedId->CrcMode());
                if (id.Hash() % BaseDomainsCount == expectedValue) {
                    *patchedId = id;
                    return true;
                }

            } while(extraCookie && steps < MaxStepsForFindingId);

            return false;
        }

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringBuilder str;
            str << "TEvPatch {OriginalGroupId# " << OriginalGroupId;
            str << " OriginalId# " << OriginalId;
            str << " PatchedId# " << PatchedId;
            str << " Deadline# " << Deadline.MilliSeconds();
            str << " DiffCount# " << DiffCount;
            for (ui32 idx = 0; idx < DiffCount; ++idx) {
                str << ' ';
                Diffs[idx].Output(str);
            }
            str << '}';
            return str;
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this) + sizeof(TDiff) * DiffCount;
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvPatchResult> MakeErrorResponse(NKikimrProto::EReplyStatus status,
                const TString& errorReason, TGroupId groupId);
    };

    struct TEvPatchResult
        : TEventLocal<TEvPatchResult, EvPatchResult>
        , TEvResultCommon
    {
        const TLogoBlobID Id;
        const TStorageStatusFlags StatusFlags;
        const TGroupId GroupId;
        const float ApproximateFreeSpaceShare; // 0.f has special meaning 'data could not be obtained'
        mutable NLWTrace::TOrbit Orbit;

        TEvPatchResult(NKikimrProto::EReplyStatus status, const TLogoBlobID &id, TStorageStatusFlags statusFlags,
                TGroupId groupId, float approximateFreeSpaceShare)
            : TEvResultCommon(status)
            , Id(id)
            , StatusFlags(statusFlags)
            , GroupId(groupId)
            , ApproximateFreeSpaceShare(approximateFreeSpaceShare)
        {
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&id, sizeof(id));
        }

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringBuilder str;
            str << "TEvPatchResult {Id# " << Id;
            str << " Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " StatusFlags# " << StatusFlags;
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << " ApproximateFreeSpaceShare# " << ApproximateFreeSpaceShare;
            str << "}";
            return str;
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvInplacePatch
        : TEventLocal<TEvInplacePatch, EvInplacePatch>
        , TEvRequestCommon
    {
        using TDiff = TEvPatch::TDiff;

        const TLogoBlobID OriginalId;
        const TLogoBlobID PatchedId;

        TArrayHolder<TDiff> Diffs;
        const ui64 DiffCount;
        const TInstant Deadline;
        mutable NLWTrace::TOrbit Orbit;

        TEvInplacePatch(const TLogoBlobID &originalId, const TLogoBlobID &patchedId, TArrayHolder<TDiff> &&diffs,
                ui64 diffCount, TInstant deadline)
            : OriginalId(originalId)
            , PatchedId(patchedId)
            , Diffs(std::move(diffs))
            , DiffCount(diffCount)
            , Deadline(deadline)
        {
            TEvPatch::CheckContructorArgs(originalId, patchedId, Diffs, DiffCount);
        }

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringBuilder str;
            str << "TEvInplacePatch {OriginalId# " << OriginalId;
            str << " PatchedId# " << PatchedId;
            str << " Deadline# " << Deadline.MilliSeconds();
            str << " DiffCount# " << DiffCount;
            for (ui32 idx = 0; idx < DiffCount; ++idx) {
                str << ' ';
                Diffs[idx].Output(str);
            }
            str << '}';
            return str;
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this) + sizeof(TDiff) * DiffCount;
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvInplacePatchResult> MakeErrorResponse(NKikimrProto::EReplyStatus status,
                const TString& errorReason);
    };

    struct TEvInplacePatchResult : public TEventLocal<TEvInplacePatchResult, EvInplacePatchResult> {
        NKikimrProto::EReplyStatus Status;
        const TLogoBlobID Id;
        const TStorageStatusFlags StatusFlags;
        const float ApproximateFreeSpaceShare; // 0.f has special meaning 'data could not be obtained'
        TString ErrorReason;
        mutable NLWTrace::TOrbit Orbit;

        TEvInplacePatchResult(NKikimrProto::EReplyStatus status, const TLogoBlobID &id, TStorageStatusFlags statusFlags,
                float approximateFreeSpaceShare)
            : Status(status)
            , Id(id)
            , StatusFlags(statusFlags)
            , ApproximateFreeSpaceShare(approximateFreeSpaceShare)
        {
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(&id, sizeof(id));
        }

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringBuilder str;
            str << "TEvPatchResult {Id# " << Id;
            str << " Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " StatusFlags# " << StatusFlags;
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << " ApproximateFreeSpaceShare# " << ApproximateFreeSpaceShare;
            str << "}";
            return str;
        }

        TString ToString() const {
            return Print(false);
        }
    };

    // special kind of request, strictly used for tablet discovery
    // returns logoblobid of last known control-channel (zero) entry.
    struct TEvDiscover
        : TEventLocal<TEvDiscover, EvDiscover>
        , TEvRequestCommon
    {
        const ui64 TabletId;
        const ui32 MinGeneration;
        const TInstant Deadline;
        const bool ReadBody;
        const bool DiscoverBlockedGeneration;
        const ui32 ForceBlockedGeneration;
        const bool FromLeader;

        TEvDiscover(TCloneEventPolicy, const TEvDiscover& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , TabletId(origin.TabletId)
            , MinGeneration(origin.MinGeneration)
            , Deadline(origin.Deadline)
            , ReadBody(origin.ReadBody)
            , DiscoverBlockedGeneration(origin.DiscoverBlockedGeneration)
            , ForceBlockedGeneration(origin.ForceBlockedGeneration)
            , FromLeader(origin.FromLeader)
        {}

        TEvDiscover(ui64 tabletId, ui32 minGeneration, bool readBody, bool discoverBlockedGeneration,
                TInstant deadline, ui32 forceBlockedGeneration, bool fromLeader)
            : TabletId(tabletId)
            , MinGeneration(minGeneration)
            , Deadline(deadline)
            , ReadBody(readBody)
            , DiscoverBlockedGeneration(discoverBlockedGeneration)
            , ForceBlockedGeneration(forceBlockedGeneration)
            , FromLeader(fromLeader)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvDiscover {TabletId# " << TabletId;
            str << " MinGeneration# " << MinGeneration;
            str << " ReadBody# " << (ReadBody ? "true" : "false");
            str << " DiscoverBlockedGeneration# " << (DiscoverBlockedGeneration ? "true" : "false");
            str << " ForceBlockedGeneration# " << ForceBlockedGeneration;
            str << " FromLeader# " << (FromLeader ? "true" : "false");
            str << " Deadline# " << Deadline.MilliSeconds();
            if (DataKind != NKikimrBlobStorage::TDataKind::USER) {
                str << " DataKind# " << NKikimrBlobStorage::TDataKind::E_Name(DataKind);
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvDiscoverResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvDiscoverResult
        : TEventLocal<TEvDiscoverResult, EvDiscoverResult>
        , TEvResultCommon
    {
        TLogoBlobID Id;
        ui32 MinGeneration;
        TString Buffer;
        ui32 BlockedGeneration;

        TEvDiscoverResult(NKikimrProto::EReplyStatus status, ui32 minGeneration, ui32 blockedGeneration)
            : TEvResultCommon(status)
            , MinGeneration(minGeneration)
            , BlockedGeneration(blockedGeneration)
        {
            Y_DEBUG_ABORT_UNLESS(status != NKikimrProto::OK);
        }

        TEvDiscoverResult(const TLogoBlobID &id, ui32 minGeneration, const TString &buffer)
            : TEvResultCommon(NKikimrProto::OK)
            , Id(id)
            , MinGeneration(minGeneration)
            , Buffer(buffer)
            , BlockedGeneration(0)
        {}

        TEvDiscoverResult(const TLogoBlobID &id, ui32 minGeneration, const TString &buffer, ui32 blockedGeneration)
            : TEvResultCommon(NKikimrProto::OK)
            , Id(id)
            , MinGeneration(minGeneration)
            , Buffer(buffer)
            , BlockedGeneration(blockedGeneration)
        {}

        TString Print(bool isFull) const {
            TStringStream str;
            str << "TEvDiscoverResult {Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " BlockedGeneration# " << BlockedGeneration;
            str << " Id# " << Id.ToString();
            str << " Size# " << Buffer.size();
            str << " MinGeneration# " << MinGeneration;
            if (isFull) {
                str << " Buffer# " << Buffer.Quote();
            }
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvRange
        : TEventLocal<TEvRange, EvRange>
        , TEvRequestCommon
    {
        ui64 TabletId;
        TLogoBlobID From;
        TLogoBlobID To;
        const TInstant Deadline;
        bool MustRestoreFirst;
        bool IsIndexOnly;
        ui32 ForceBlockedGeneration;
        bool Decommission = false;

        TEvRange(TCloneEventPolicy, const TEvRange& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , TabletId(origin.TabletId)
            , From(origin.From)
            , To(origin.To)
            , Deadline(origin.Deadline)
            , MustRestoreFirst(origin.MustRestoreFirst)
            , IsIndexOnly(origin.IsIndexOnly)
            , ForceBlockedGeneration(origin.ForceBlockedGeneration)
            , Decommission(origin.Decommission)
        {}

        TEvRange(ui64 tabletId, const TLogoBlobID &from, const TLogoBlobID &to, const bool mustRestoreFirst,
                TInstant deadline, bool isIndexOnly = false, ui32 forceBlockedGeneration = 0)
            : TabletId(tabletId)
            , From(from)
            , To(to)
            , Deadline(deadline)
            , MustRestoreFirst(mustRestoreFirst)
            , IsIndexOnly(isIndexOnly)
            , ForceBlockedGeneration(forceBlockedGeneration)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvRange {TabletId# " << TabletId;
            str << " From# " << From.ToString();
            str << " To# " << To.ToString();
            str << " Deadline# " << Deadline.MilliSeconds();
            str << " MustRestoreFirst# " << (MustRestoreFirst ? "true" : "false");
            if (DataKind != NKikimrBlobStorage::TDataKind::USER) {
                str << " DataKind# " << NKikimrBlobStorage::TDataKind::E_Name(DataKind);
            }
            if (ForceBlockedGeneration)
                str << " ForceBlock: " << ForceBlockedGeneration;
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvRangeResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvRangeResult
        : TEventLocal<TEvRangeResult, EvRangeResult>
        , TEvResultCommon
    {
        struct TResponse {
            TLogoBlobID Id;
            TString Buffer;
            bool Keep = false;
            bool DoNotKeep = false;

            TResponse()
            {}

            TResponse(const TLogoBlobID &id, const TString &x, bool keep = false, bool doNotKeep = false)
                : Id(id)
                , Buffer(x)
                , Keep(keep)
                , DoNotKeep(doNotKeep)
            {}
        };

        TLogoBlobID From;
        TLogoBlobID To;

        TVector<TResponse> Responses;
        const ui32 GroupId;

        TEvRangeResult(NKikimrProto::EReplyStatus status, const TLogoBlobID &from, const TLogoBlobID &to, TGroupId groupId)
            : TEvResultCommon(status)
            , From(from)
            , To(to)
            , GroupId(groupId.GetRawId())
        {}

        TEvRangeResult(NKikimrProto::EReplyStatus status, const TLogoBlobID &from, const TLogoBlobID &to, ui32 groupId)
            : TEvResultCommon(status)
            , From(from)
            , To(to)
            , GroupId(groupId)
        {}

        TString Print(bool isFull) const {
            TStringStream str;
            str << "TEvRangeResult {Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " From# " << From.ToString();
            str << " To# " << To.ToString();
            str << " Size# " << Responses.size();
            for (ui32 i = 0; i < Responses.size(); ++i) {
                const TResponse &response = Responses[i];
                str << " {" << response.Id.ToString();
                str << " Size# " << response.Buffer.size();
                if (isFull) {
                    str << " Buffer# " << response.Buffer.Quote();
                }
                str << "}";
            }
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvCollectGarbage
        : TEventLocal<TEvCollectGarbage, EvCollectGarbage>
        , TEvRequestCommon
    {
        ui64 TabletId;
        ui32 RecordGeneration;
        ui32 PerGenerationCounter; // monotone increasing cmd counter for RecordGeneration
        ui32 Channel;

        THolder<TVector<TLogoBlobID> > Keep;
        THolder<TVector<TLogoBlobID> > DoNotKeep;
        TInstant Deadline;

        ui32 CollectGeneration;
        ui32 CollectStep;

        // if set to true, this barrier does not take keep flags into account and is treated separately from soft barriers;
        // this means that all data before the hard barrier is destroyed without taking keep flags into account
        bool Hard;

        bool Collect;

        bool IsMultiCollectAllowed;
        bool IsMonitored = true;

        bool IgnoreBlock = false;
        bool RequirePromotionQuorum = false; // Mirror3dc repair also needs the next configuration's acknowledgements

        bool Decommission = false;
        ui64 DecommissionTabletId = 0; // bind cleanup to the depot that issued it

        const TWriteSource WriteSource;

        TEvCollectGarbage(TCloneEventPolicy, const TEvCollectGarbage& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , TabletId(origin.TabletId)
            , RecordGeneration(origin.RecordGeneration)
            , PerGenerationCounter(origin.PerGenerationCounter)
            , Channel(origin.Channel)
            , Keep(origin.Keep ? MakeHolder<TVector<TLogoBlobID>>(*origin.Keep) : nullptr)
            , DoNotKeep(origin.DoNotKeep ? MakeHolder<TVector<TLogoBlobID>>(*origin.DoNotKeep) : nullptr)
            , Deadline(origin.Deadline)
            , CollectGeneration(origin.CollectGeneration)
            , CollectStep(origin.CollectStep)
            , Hard(origin.Hard)
            , Collect(origin.Collect)
            , IsMultiCollectAllowed(origin.IsMultiCollectAllowed)
            , IsMonitored(origin.IsMonitored)
            , IgnoreBlock(origin.IgnoreBlock)
            , RequirePromotionQuorum(origin.RequirePromotionQuorum)
            , Decommission(origin.Decommission)
            , DecommissionTabletId(origin.DecommissionTabletId)
            , WriteSource(origin.WriteSource)
        {}

        TEvCollectGarbage(ui64 tabletId, ui32 recordGeneration, ui32 perGenerationCounter, ui32 channel,
                bool collect, ui32 collectGeneration,
                ui32 collectStep, TVector<TLogoBlobID> *keep, TVector<TLogoBlobID> *doNotKeep, TInstant deadline,
                bool isMultiCollectAllowed, TWriteSource writeSource = UnknownWriteSource(), bool hard = false,
                bool ignoreBlock = false)
            : TabletId(tabletId)
            , RecordGeneration(recordGeneration)
            , PerGenerationCounter(perGenerationCounter)
            , Channel(channel)
            , Keep(keep)
            , DoNotKeep(doNotKeep)
            , Deadline(deadline)
            , CollectGeneration(collectGeneration)
            , CollectStep(collectStep)
            , Hard(hard)
            , Collect(collect)
            , IsMultiCollectAllowed(isMultiCollectAllowed)
            , IgnoreBlock(ignoreBlock)
            , WriteSource(writeSource)
        {}

        // Keep compatibility with the pre-TWriteSource argument order.
        TEvCollectGarbage(ui64 tabletId, ui32 recordGeneration, ui32 perGenerationCounter, ui32 channel,
                bool collect, ui32 collectGeneration,
                ui32 collectStep, TVector<TLogoBlobID> *keep, TVector<TLogoBlobID> *doNotKeep, TInstant deadline,
                bool isMultiCollectAllowed, bool hard, bool ignoreBlock = false)
            : TEvCollectGarbage(tabletId, recordGeneration, perGenerationCounter, channel, collect, collectGeneration,
                    collectStep, keep, doNotKeep, deadline, isMultiCollectAllowed, UnknownWriteSource(), hard, ignoreBlock)
        {}

        TEvCollectGarbage(ui64 tabletId, ui32 recordGeneration, ui32 channel, bool collect, ui32 collectGeneration,
                ui32 collectStep, TVector<TLogoBlobID> *keep, TVector<TLogoBlobID> *doNotKeep, TInstant deadline,
                TWriteSource writeSource = UnknownWriteSource())
            : TabletId(tabletId)
            , RecordGeneration(recordGeneration)
            , PerGenerationCounter(0)
            , Channel(channel)
            , Keep(keep)
            , DoNotKeep(doNotKeep)
            , Deadline(deadline)
            , CollectGeneration(collectGeneration)
            , CollectStep(collectStep)
            , Hard(false)
            , Collect(collect)
            , IsMultiCollectAllowed(true)
            , WriteSource(writeSource)
        {}

        static THolder<TEvCollectGarbage> CreateHardBarrier(ui64 tabletId, ui32 recordGeneration,
                ui32 perGenerationCounter, ui32 channel, ui32 collectGeneration, ui32 collectStep, TInstant deadline,
                TWriteSource writeSource = UnknownWriteSource()) {
            return THolder<TEvCollectGarbage>(NActors::NewEvent<TEvCollectGarbage>(
                    tabletId, recordGeneration, perGenerationCounter, channel,
                    true /*collect*/, collectGeneration, collectStep, nullptr /*keep*/, nullptr /*doNotKeep*/,
                    deadline, false /*isMultiCollectAllowed*/, writeSource, true /*hard*/, false /*ignoreBlock*/));
        }

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvCollectGarbage {TabletId# " << TabletId;
            str << " RecordGeneration# " << RecordGeneration;
            str << " PerGenerationCounter# " << PerGenerationCounter;
            str << " Channel# " << Channel;
            str << " Deadline# " << Deadline.MilliSeconds();
            str << " Collect# " << (Collect ? "true" : "false");
            if (Collect) {
                str << " CollectGeneration# " << CollectGeneration;
                str << " CollectStep# " << CollectStep;
            }
            str << " Hard# " << (Hard ? "true" : "false");
            str << " IsMultiCollectAllowed# " << IsMultiCollectAllowed;
            str << " IsMonitored# " << IsMonitored;
            if (Keep.Get()) {
                str << " KeepSize# " << Keep->size() << " {";
                for (ui32 i = 0; i < Keep->size(); ++i) {
                    str << "Id# " << (*Keep)[i].ToString();
                }
                str << "}";
            }
            if (DoNotKeep.Get()) {
                str << " DoNotKeepSize# " << DoNotKeep->size() << " {";
                for (ui32 i = 0; i < DoNotKeep->size(); ++i) {
                    str << "Id# " << (*DoNotKeep)[i].ToString();
                }
                str << "}";
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        static ui64 PerGenerationCounterStepSize(TVector<TLogoBlobID> *keep, TVector<TLogoBlobID> *doNotKeep) {
            ui64 keepCount = keep ? keep->size() : 0;
            ui64 doNotKeepCount = doNotKeep ? doNotKeep->size() : 0;
            ui64 totalFlags = keepCount + doNotKeepCount;
            ui64 extraSteps = (totalFlags + MaxCollectGarbageFlagsPerMessage - 1) / MaxCollectGarbageFlagsPerMessage;
            ui64 stepSize = Max(ui64(1ull), extraSteps);
            return stepSize;
        }

        ui64 PerGenerationCounterStepSize() const {
            return PerGenerationCounterStepSize(Keep.Get(), DoNotKeep.Get());
        }

        ui32 CalculateSize() const {
            return sizeof(*this) + ((Keep ? Keep->size() : 0) + (DoNotKeep ? DoNotKeep->size() : 0)) * sizeof(TLogoBlobID);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvCollectGarbageResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvCollectGarbageResult
        : TEventLocal<TEvCollectGarbageResult, EvCollectGarbageResult>
        , TEvResultCommon
    {
        ui64 TabletId;
        ui32 RecordGeneration;
        ui32 PerGenerationCounter;
        ui32 Channel;

        TEvCollectGarbageResult(NKikimrProto::EReplyStatus status, ui64 tabletId,
                ui32 recordGeneration, ui32 perGenerationCounter, ui32 channel)
            : TEvResultCommon(status)
            , TabletId(tabletId)
            , RecordGeneration(recordGeneration)
            , PerGenerationCounter(perGenerationCounter)
            , Channel(channel)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvCollectGarbageResult {TabletId# " << TabletId;
            str << " RecordGeneration# " << RecordGeneration;
            str << " PerGenerationCounter# " << PerGenerationCounter;
            str << " Channel# " << Channel;
            str << " Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvStatus
        : TEventLocal<TEvStatus, EvStatus>
        , TEvRequestCommon
    {
        const TInstant Deadline;

        TEvStatus(TCloneEventPolicy, const TEvStatus& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , Deadline(origin.Deadline)
        {}

        TEvStatus(TInstant deadline)
            : Deadline(deadline)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvStatus {Deadline# " << Deadline.MilliSeconds()
                << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }

        ui32 CalculateSize() const {
            return sizeof(*this);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvStatusResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvStatusResult
        : TEventLocal<TEvStatusResult, EvStatusResult>
        , TEvResultCommon
    {
        TStorageStatusFlags StatusFlags;
        float ApproximateFreeSpaceShare = 0.0f; // zero means absence of correct data

        TEvStatusResult(NKikimrProto::EReplyStatus status, TStorageStatusFlags statusFlags, float approximateFreeSpaceShare = 0.0f)
            : TEvResultCommon(status)
            , StatusFlags(statusFlags)
            , ApproximateFreeSpaceShare(approximateFreeSpaceShare)
        {}

        TString Print(bool isFull) const {
            Y_UNUSED(isFull);
            TStringStream str;
            str << "TEvStatusResult {Status# " << NKikimrProto::EReplyStatus_Name(Status).data();
            str << " StatusFlags# ";
            StatusFlags.Output(str);
            if (ErrorReason.size()) {
                str << " ErrorReason# \"" << ErrorReason << "\"";
            }
            str << "}";
            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvAssimilate
        : TEventLocal<TEvAssimilate, EvAssimilate>
        , TEvRequestCommon
    {
        std::optional<ui64> SkipBlocksUpTo;
        std::optional<std::tuple<ui64, ui8>> SkipBarriersUpTo;
        std::optional<TLogoBlobID> SkipBlobsUpTo;
        bool IgnoreDecommitState;
        bool Reverse;
        std::optional<ui32> ExpectedGeneration;
        bool IncludePartPlacement = false;
        // The group is in another pile: let a node of that pile merge the copies of records from different VDisks. It has no
        // effect along with IncludePartPlacement.
        bool ReduceInterpileTraffic = false;

        TEvAssimilate(TCloneEventPolicy, const TEvAssimilate& origin)
            : TEvRequestCommon(CloneEventPolicy, origin)
            , SkipBlocksUpTo(origin.SkipBlocksUpTo)
            , SkipBarriersUpTo(origin.SkipBarriersUpTo)
            , SkipBlobsUpTo(origin.SkipBlobsUpTo)
            , IgnoreDecommitState(origin.IgnoreDecommitState)
            , Reverse(origin.Reverse)
            , ExpectedGeneration(origin.ExpectedGeneration)
            , IncludePartPlacement(origin.IncludePartPlacement)
            , ReduceInterpileTraffic(origin.ReduceInterpileTraffic)
        {}

        TEvAssimilate(std::optional<ui64> skipBlocksUpTo, std::optional<std::tuple<ui64, ui8>> skipBarriersUpTo,
                std::optional<TLogoBlobID> skipBlobsUpTo, bool ignoreDecommitState, bool reverse)
            : SkipBlocksUpTo(skipBlocksUpTo)
            , SkipBarriersUpTo(skipBarriersUpTo)
            , SkipBlobsUpTo(skipBlobsUpTo)
            , IgnoreDecommitState(ignoreDecommitState)
            , Reverse(reverse)
        {}

        TString Print(bool /*isFull*/) const {
            return ToString();
        }

        TString ToString() const {
            TStringStream str;
            str << "TEvAssimilate {Reverse# " << Reverse;
            if (SkipBlocksUpTo) {
                str << " SkipBlocksUpTo# " << *SkipBlocksUpTo;
            }
            if (SkipBarriersUpTo) {
                auto& [tabletId, channel] = *SkipBarriersUpTo;
                str << " SkipBarriersUpTo# " << tabletId << ':' << (int)channel;
            }
            if (SkipBlobsUpTo) {
                str << " SkipBlobsUpTo# ";
                SkipBlobsUpTo->Out(str);
            }
            if (ReduceInterpileTraffic) {
                str << " ReduceInterpileTraffic# " << ReduceInterpileTraffic;
            }
            str << "}";
            return str.Str();
        }

        ui32 CalculateSize() const {
            return sizeof(*this);
        }

        void ToSpan(NWilson::TSpan& span) const;

        std::unique_ptr<TEvAssimilateResult> MakeErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
            TGroupId groupId);
    };

    struct TEvAssimilateResult
        : TEventLocal<TEvAssimilateResult, EvAssimilateResult>
        , TEvResultCommon
    {
        struct TBlock {
            ui64 TabletId = 0;
            ui32 BlockedGeneration = 0;

            TString ToString() const {
                TStringStream str;
                Output(str);
                return str.Str();
            }

            void Output(IOutputStream& s) const {
                s << "{" << TabletId << "=>" << BlockedGeneration << "}";
            }

            auto GetKey() const {
                return std::tie(TabletId);
            }
        };

        struct TBarrier {
            struct TValue {
                ui32 RecordGeneration = 0;
                ui32 PerGenerationCounter = 0;
                ui32 CollectGeneration = 0;
                ui32 CollectStep = 0;

                void Output(IOutputStream& s) const {
                    if (RecordGeneration || PerGenerationCounter || CollectGeneration || CollectGeneration) {
                        s << "{" << RecordGeneration << ":" << PerGenerationCounter << "=>" << CollectGeneration
                            << ":" << CollectStep << "}";
                    }
                }
            };

            ui64 TabletId = 0;
            ui8 Channel = 0;
            TValue Soft;
            TValue Hard;

            TString ToString() const {
                TStringStream str;
                Output(str);
                return str.Str();
            }

            void Output(IOutputStream& s) const {
                s << "{" << TabletId << ":" << int(Channel) << "=>soft";
                Soft.Output(s);
                s << "/hard";
                Hard.Output(s);
                s << "}";
            }

            auto GetKey() const {
                return std::tie(TabletId, Channel);
            }
        };

        struct TBlob {
            TLogoBlobID Id;
            bool Keep = false;
            bool DoNotKeep = false;
            // some disk has a part of the blob; a disk may have a record of the blob with flags only, e.g. a Keep flag
            // that has come before the data
            bool HasData = true;

            // Masks of subgroup positions holding each part, populated for a placement scan.
            TStackVec<ui16, TBlobStorageGroupType::MaxTotalParts> PartDisks{};
            // The placement scan has found all the parts in their places, so there is nothing to restore. It isn't set when
            // this is not known, which is always the case for groups without VDisks and for mirror-3-dc not in normal state.
            bool Complete = false;

            TString ToString() const {
                TStringStream str;
                Output(str);
                return str.Str();
            }

            void Output(IOutputStream& s) const {
                Id.Out(s);
                if (Keep) {
                    s << "k";
                }
                if (DoNotKeep) {
                    s << "d";
                }
                if (!HasData) {
                    s << "n";
                }
            }

            auto GetKey() const {
                return std::tie(Id);
            }
        };

        std::deque<TBlock> Blocks;
        std::deque<TBarrier> Barriers;
        std::deque<TBlob> Blobs;
        ui64 ReplyBytes = 0; // total size of the replies (from VDisks, or a merged one) the proxy has got for this result

        TEvAssimilateResult(NKikimrProto::EReplyStatus status, TString errorReason = {})
            : TEvResultCommon(status)
        {
            ErrorReason = std::move(errorReason);
        }

        TString Print(bool isFull) const {
            TStringStream str;
            str << "TEvAssimilateResult {"
                << "Status# " << NKikimrProto::EReplyStatus_Name(Status)
                << " ErrorReason# '" << ErrorReason << "'";

            auto out = [&](const char *name, auto& container) {
                str << " " << name << "# ";
                if (isFull) {
                    str << "[";
                    for (auto it = container.begin(); it != container.end(); ++it) {
                        if (it != container.begin()) {
                            str << " ";
                        }
                        it->Output(str);
                    }
                    str << "]";
                } else {
                    str << "size=" << container.size();
                }
            };

            out("Blocks", Blocks);
            out("Barriers", Barriers);
            out("Blobs", Blobs);

            str << "}";

            return str.Str();
        }

        TString ToString() const {
            return Print(false);
        }
    };

    struct TEvConfigureProxy;
    struct TEvUpdateGroupInfo;

    struct TEvVMovedPatch;
    struct TEvVMovedPatchResult;
    struct TEvVInplacePatch;
    struct TEvVInplacePatchResult;
    struct TEvVPut;
    struct TEvVPutResult;
    struct TEvVMultiPut;
    struct TEvVMultiPutResult;
    struct TEvVGet;
    struct TEvVGetResult;
    struct TEvVPatchStart;
    struct TEvVPatchFoundParts;
    struct TEvVPatchDiff;
    struct TEvVPatchResult;
    struct TEvVPatchXorDiff;
    struct TEvVPatchXorDiffResult;
    struct TEvVBlock;
    struct TEvVBlockResult;
    struct TEvVGetBlock;
    struct TEvVGetBlockResult;
    struct TEvVCollectGarbage;
    struct TEvVCollectGarbageResult;
    struct TEvVGetBarrier;
    struct TEvVGetBarrierResult;
    struct TEvVSyncGuid;
    struct TEvVSyncGuidResult;
    struct TEvVSync;
    struct TEvVSyncResult;
    struct TEvVSyncFull;
    struct TEvVSyncFullResult;
    struct TEvVStatus;
    struct TEvVStatusResult;
    struct EvVBaldSyncLog;
    struct EvVBaldSyncLogResult;
    struct TEvVDbStat;
    struct TEvVDbStatResult;
    struct TEvVCheckReadiness;
    struct TEvVCheckReadinessResult;
    struct TEvVCompact;
    struct TEvVCompactResult;
    struct TEvVBaldSyncLog;
    struct TEvVBaldSyncLogResult;
    struct TEvVWindowChange;
    struct TEvLocalRecoveryDone;
    struct THullChange;
    struct TEvVReadyNotify;
    struct TEvEnrichNotYet;
    struct TEvCaptureVDiskLayout;
    struct TEvCaptureVDiskLayoutResult;
    struct TEvVDefrag;
    struct TEvVDefragResult;
    struct TEvVAssimilate;
    struct TEvVAssimilateResult;
    struct TEvVTakeSnapshot;
    struct TEvVTakeSnapshotResult;
    struct TEvVReleaseSnapshot;
    struct TEvVReleaseSnapshotResult;
    struct TEvVDiskLeaderElectionHello;
    struct TEvVDiskLeaderElectionHelloResult;
    struct TEvVDiskLeaderElectionRequestVote;
    struct TEvVDiskLeaderElectionRequestVoteResult;
    struct TEvVDiskLeaderElectionHeartbeat;
    struct TEvVDiskLeaderElectionHeartbeatResult;
    struct TEvVDiskLeaderElectionLeaderRemoved;
    struct TEvVDiskLeaderElectionStateReport;


    struct TEvControllerRegisterNode;
    struct TEvControllerSelectGroups;
    struct TEvControllerGetGroup;
    struct TEvControllerUpdateDiskStatus;
    struct TEvControllerUpdateGroupStat;
    struct TEvControllerUpdateNodeDrives;
    struct TEvControllerNodeServiceSetUpdate;
    struct TEvControllerProposeGroupKey;
    struct TEvControllerSelectGroupsResult;
    struct TEvControllerNodeReport;
    struct TEvControllerConfigRequest;
    struct TEvControllerConfigResponse;
    struct TEvControllerScrubQueryStartQuantum;
    struct TEvControllerScrubStartQuantum;
    struct TEvControllerScrubQuantumFinished;
    struct TEvControllerScrubReportQuantumInProgress;
    struct TEvRequestControllerInfo;
    struct TEvResponseControllerInfo;
    struct TEvControllerGroupDecommittedNotify;
    struct TEvControllerGroupDecommittedResponse;
    struct TEvControllerGroupMetricsExchange;
    struct TEvPutVDiskToReadOnly;
    struct TEvControllerProposeConfigRequest;
    struct TEvControllerProposeConfigResponse;
    struct TEvControllerConsoleCommitRequest;
    struct TEvControllerConsoleCommitResponse;
    struct TEvControllerValidateConfigRequest;
    struct TEvControllerValidateConfigResponse;
    struct TEvControllerReplaceConfigRequest;
    struct TEvControllerReplaceConfigResponse;
    struct TEvControllerShredRequest;
    struct TEvControllerShredResponse;
    struct TEvControllerFetchConfigRequest;
    struct TEvControllerFetchConfigResponse;
    struct TEvControllerDistconfRequest;
    struct TEvControllerDistconfResponse;
    struct TEvControllerUpdateSyncerState;
    struct TEvControllerSubscribeDatabaseSpace;
    struct TEvControllerQueryBridgeStorage;
    struct TEvControllerQueryBridgeStorageResult;
    struct TEvControllerSetBackupCredentials;
    struct TEvControllerSetBackupCredentialsResult;
    struct TEvControllerDatabaseSpaceState;

    struct TEvControllerAllocateDDiskBlockGroup;
    struct TEvControllerAllocateDDiskBlockGroupResult;
    struct TEvControllerDDiskInfoListTablets;
    struct TEvControllerDDiskInfoListTabletsResult;
    struct TEvControllerDDiskInfoGetTablet;
    struct TEvControllerDDiskInfoGetTabletResult;
    struct TEvControllerDDiskInfoTabletRevisionChanged;

    struct TEvMonStreamQuery;
    struct TEvMonStreamActorDeathNote;

    struct TEvDropDonor;
    struct TEvBunchOfEvents;

    struct TEvAskRestartVDisk;
    struct TEvAskWardenRestartPDisk;
    struct TEvAskWardenRestartPDiskResult;
    struct TEvNotifyWardenPDiskRestarted;
};

// EPutHandleClass defines BlobStorage queue to a request to
static inline NKikimrBlobStorage::EVDiskQueueId HandleClassToQueueId(NKikimrBlobStorage::EPutHandleClass cls) {
    switch (cls) {
        case NKikimrBlobStorage::EPutHandleClass::TabletLog:
            return NKikimrBlobStorage::EVDiskQueueId::PutTabletLog;
        case NKikimrBlobStorage::EPutHandleClass::AsyncBlob:
            return NKikimrBlobStorage::EVDiskQueueId::PutAsyncBlob;
        case NKikimrBlobStorage::EPutHandleClass::UserData:
            return NKikimrBlobStorage::EVDiskQueueId::PutUserData;
        default:
            Y_ABORT("Unexpected case");
    }
}

    // EGetHandleClass defines BlobStorage queue to a request to
    static inline NKikimrBlobStorage::EVDiskQueueId HandleClassToQueueId(NKikimrBlobStorage::EGetHandleClass cls) {
        switch (cls) {
            case NKikimrBlobStorage::EGetHandleClass::AsyncRead:
                return NKikimrBlobStorage::EVDiskQueueId::GetAsyncRead;
            case NKikimrBlobStorage::EGetHandleClass::FastRead:
                return NKikimrBlobStorage::EVDiskQueueId::GetFastRead;
            case NKikimrBlobStorage::EGetHandleClass::Discover:
                return NKikimrBlobStorage::EVDiskQueueId::GetDiscover;
            case NKikimrBlobStorage::EGetHandleClass::LowRead:
                return NKikimrBlobStorage::EVDiskQueueId::GetLowRead;
            default:
                Y_ABORT("Unexpected case");
        }
    }


inline bool SendPutToGroup(const TActorContext &ctx, ui32 groupId, TTabletStorageInfo *storage,
        THolder<TEvBlobStorage::TEvPut> event, ui64 cookie = 0, NWilson::TTraceId traceId = {}) {
    auto checkGroupId = [&] {
        const TLogoBlobID &id = event->Id;
        const ui32 expectedGroupId = storage->GroupFor(id.Channel(), id.Generation());
        return id.TabletID() == storage->TabletID && expectedGroupId != Max<ui32>() && groupId == expectedGroupId;
    };
    Y_ABORT_UNLESS(checkGroupId(), "groupId# %" PRIu32 " does not match actual one LogoBlobId# %s", groupId,
        event->Id.ToString().data());
    return SendToBSProxy(ctx, groupId, event.Release(), cookie, std::move(traceId));
    // TODO(alexvru): check if return status is actually needed?
}

inline bool SendPatchToGroup(const TActorContext &ctx, ui32 groupId, TTabletStorageInfo *storage,
        THolder<TEvBlobStorage::TEvPatch> event, ui64 cookie = 0, NWilson::TTraceId traceId = {}) {
    auto checkGroupId = [&] {
        const TLogoBlobID &id = event->PatchedId;
        const ui32 expectedGroupId = storage->GroupFor(id.Channel(), id.Generation());
        const TLogoBlobID &originalId = event->OriginalId;
        const ui32 expectedOriginalGroupId = storage->GroupFor(originalId.Channel(), originalId.Generation());
        return id.TabletID() == storage->TabletID && expectedGroupId != Max<ui32>() && groupId == expectedGroupId && event->OriginalGroupId == expectedOriginalGroupId;
    };
    Y_VERIFY_S(checkGroupId(), "groupIds# (" << event->OriginalGroupId << ',' << groupId << ") does not match actual ones LogoBlobIds# (" <<
        event->OriginalId.ToString() << ',' << event->PatchedId.ToString() << ')');
    return SendToBSProxy(ctx, groupId, event.Release(), cookie, std::move(traceId));
    // TODO(alexvru): check if return status is actually needed?
}

} // NKikimr
