#pragma once
#include "defs.h"

#include "vdisk_performance_params.h"
#include "blob_header_mode.h"
#include "vdisk_events_quoter.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/protos/blobstorage_vdisk_config.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/base/feature_flags.h>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Every VDisk has a config, this is it
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    struct TVDiskConfig : public TThrRefBase {

        using EKind = NKikimrBlobStorage::TVDiskKind::EVDiskKind;

        // Base info provided while constructing TVDiskConfig
        struct TBaseInfo {
            TVDiskIdShort VDiskIdShort;
            TActorId PDiskActorID;
            ui64 InitOwnerRound = 0;
            ui64 PDiskGuid = 0;
            ui32 PDiskId = 0;
            NPDisk::EDeviceType DeviceType = NPDisk::DEVICE_TYPE_UNKNOWN;
            ui32 VDiskSlotId = 0;
            EKind Kind = NKikimrBlobStorage::TVDiskKind::Default;
            // name of the storage pool this VDisk belongs to
            TString StoragePoolName;
            // is the donor mode enabled for this disk? (no communication with group, actually, no group -- only reads)
            const bool DonorMode = false;
            // a set of donor disks for this one
            std::vector<std::pair<TVDiskID, TActorId>> DonorDiskIds;
            // replication quoters
            TReplQuoter::TPtr ReplPDiskReadQuoter;
            TReplQuoter::TPtr ReplPDiskWriteQuoter;
            TReplQuoter::TPtr ReplNodeRequestQuoter;
            TReplQuoter::TPtr ReplNodeResponseQuoter;
            TDuration YardInitDelay = TDuration::Zero();
            const ui64 ScrubCookie = 0;
            const ui64 WhiteboardInstanceGuid = 0;
            // handle only read requests: needed when VDisk can't write, e.g. no disk space, but still has the data
            const bool ReadOnly = false;

            TBaseInfo(
                    const TVDiskIdShort &vDiskIdShort,
                    const TActorId &pDiskActorId,
                    ui64 pDiskGuid,
                    ui32 pdiskId,
                    NPDisk::EDeviceType deviceType,
                    ui32 vdiskSlotId,
                    EKind kind,
                    ui64 initOwnerRound,
                    TString storagePoolName,
                    const bool donorMode = false,
                    std::vector<std::pair<TVDiskID, TActorId>> donorDiskIds = {},
                    ui64 scrubCookie = 0,
                    ui64 whiteboardInstanceGuid = 0,
                    const bool readOnly = false
            )
                : VDiskIdShort(vDiskIdShort)
                , PDiskActorID(pDiskActorId)
                , InitOwnerRound(initOwnerRound)
                , PDiskGuid(pDiskGuid)
                , PDiskId(pdiskId)
                , DeviceType(deviceType)
                , VDiskSlotId(vdiskSlotId)
                , Kind(kind)
                , StoragePoolName(storagePoolName)
                , DonorMode(donorMode)
                , DonorDiskIds(std::move(donorDiskIds))
                , ScrubCookie(scrubCookie)
                , WhiteboardInstanceGuid(whiteboardInstanceGuid)
                , ReadOnly(readOnly)
            {}

            TBaseInfo(const TBaseInfo &) = default;
            TBaseInfo &operator=(const TBaseInfo &) = default;

            static TBaseInfo SampleForTests() {
                return TBaseInfo();
            }

        private:
            TBaseInfo() = default;
            friend class TAllVDiskKinds;
        };

        const TBaseInfo BaseInfo;

        //////////////// HULL SETTINGS //////////////////////
        // we compact fresh (mem table) by size or by time, below is the setting for time
        ui64 FreshBufSizeLogoBlobs;
        ui64 FreshBufSizeBarriers;
        ui64 FreshBufSizeBlocks;
        ui64 FreshCompThresholdLogoBlobs;
        ui64 FreshCompThresholdBarriers;
        ui64 FreshCompThresholdBlocks;
        TDuration FreshHistoryWindow;
        ui64 FreshHistoryBuckets;
        bool FreshReadReadyMode;
        bool FreshUseDreg;
        bool Level0UseDreg;
        TDuration HullCutLogDuration;
        TDuration HullCompSchedulingInterval;
        TDuration HullCompStorageRatioCalcPeriod;
        TDuration HullCompStorageRatioMaxCalcDuration;
        bool LevelCompaction;
        bool FreshCompaction;
        bool GCOnlySynced;
        bool AllowKeepFlags;
        bool CheckHugeBlobs;
        ui32 MaxLogoBlobDataSize;
        ui32 HullSstSizeInChunksFresh;
        ui32 HullSstSizeInChunksLevel;
        ui32 HeapAllocatorMaxSstInBytes;
        // Latched at VDisk start: the feature flag is set and orderNumber < N. A running VDisk does not re-read either.
        bool UseHeapAllocator = false;
        bool UseFreshLogoBlobBTree = false;
        ui32 HugeBlobsFreeChunkReservation;
        ui32 MinHugeBlobInBytes; // cluster setting for this device type
        ui32 MilestoneHugeBlobInBytes;
        ui32 HugeBlobOverhead;
        ui32 HugeBlobStepsBetweenPowersOf2;
        ui32 HullCompLevel0MaxSstsAtOnce;
        ui32 HullCompSortedPartsNum;
        double HullCompLevelRateThreshold;
        TControlWrapper HullCompFreeSpaceThresholdPerMille;
        TControlWrapper HullCompEmergencyMaxSsts;
        TControlWrapper HullCompEmergencyChunkReserve;
        TControlWrapper HullCompEmergencyEnableAtColor;
        TControlWrapper FreshCompMaxInFlightWrites;
        TControlWrapper FreshCompMaxInFlightReads;
        TControlWrapper HullCompMaxInFlightWrites;
        TControlWrapper HullCompMaxInFlightReads;
        TControlWrapper HullCompFullCompPeriodSec;
        TControlWrapper HullCompThrottlerBytesRate;
        TControlWrapper DefragThrottlerBytesRate;
        TControlWrapper MaxActiveCompactionsPerPDisk;
        double HullCompReadBatchEfficiencyThreshold;
        ui64 AnubisOsirisMaxInFly;
        EBlobHeaderMode BlobHeaderMode;

        static const ui32 TinyDiskHugeBlobStepsBetweenPowersOf2;
        static const ui32 TinyDiskHullCompLevel0MaxSstsAtOnce;
        static const ui32 TinyDiskHullCompSortedPartsNum;

        //////////////// LOG CUTTER SETTINGS ////////////////
        TDuration RecoveryLogCutterFirstDuration;
        TDuration RecoveryLogCutterRegularDuration;
        // periodically we write entry point for the database to advance recovery log
        // (we do it even if there is no data written and no compaction running)
        TDuration AdvanceEntryPointTimeout;

        ///////////// SYNCER SETTINGS ///////////////////////
        // run synchronization each SyncTimeInterval
        TDuration SyncTimeInterval;
        TDuration SyncJobTimeout;
        TDuration SyncerRLDRetryTimeout;
        TDuration AnubisTimeout;
        bool RunSyncer;
        bool RunAnubis;
        bool RunDefrag;
        bool RunScrubber;

        ///////////// SYNCLOG SETTINGS //////////////////////
        ui64 SyncLogMaxDiskAmount;
        ui64 SyncLogMaxEntryPointSize;
        ui32 SyncLogAdvisedIndexedBlockSize;
        ui64 SyncLogMaxMemAmount;

        TControlWrapper EnableLocalSyncLogDataCutting;
        TControlWrapper EnableSyncLogChunkCompression;
        TControlWrapper MaxSyncLogChunksInFlight;
        ui32 MaxSyncDataCutterChunkSize;

        ///////////// REPL SETTINGS /////////////////////////
        TDuration ReplTimeInterval;
        TDuration ReplRequestTimeout;
        TDuration ReplPlanQuantum;
        ui32 ReplMaxQuantumBytes;
        ui32 ReplMaxLostVecSize;
        ui32 ReplRequestElements;
        ui32 ReplPrefetchElements;
        ui32 ReplPrefetchDataSize;
        ui32 ReplMaxResponseSize;
        ui32 ReplInterconnectChannel;
        TDuration ReplMaxDonorNotReadyDuration;
        ui32 ReplMaxDonorNotReadyCount;
        ui32 HandoffMaxWaitQueueSize;
        ui32 HandoffMaxWaitQueueByteSize;
        ui32 HandoffMaxInFlightSize;
        ui32 HandoffMaxInFlightByteSize;
        TDuration HandoffTimeout;
        bool RunRepl;
        bool ReplPausedAtStart = false;
        TDuration ReplMaxTimeToMakeProgress;

        ///////////// SKELETON SETTINGS /////////////////////
        ui64 SkeletonFrontGets_MaxInFlightCount;
        ui64 SkeletonFrontGets_MaxInFlightCost;
        ui64 SkeletonFrontDiscover_MaxInFlightCount;
        ui64 SkeletonFrontDiscover_MaxInFlightCost;
        ui64 SkeletonFrontLogPuts_MaxInFlightCount;
        ui64 SkeletonFrontLogPuts_MaxInFlightCost;
        ui64 SkeletonFrontHugePuts_MaxInFlightCount;
        ui64 SkeletonFrontHugePuts_MaxInFlightCost;
        ui64 SkeletonFrontExtPutTabletLog_TotalCost;
        ui64 SkeletonFrontExtPutAsyncBlob_TotalCost;
        ui64 SkeletonFrontExtPutUserData_TotalCost;
        ui64 SkeletonFrontExtGetAsync_TotalCost;
        ui64 SkeletonFrontExtGetFast_TotalCost;
        ui64 SkeletonFrontExtGetDiscover_TotalCost;
        ui64 SkeletonFrontExtGetLow_TotalCost;
        TDuration SkeletonFrontWakeupPeriod;
        TDuration SkeletonFrontRequestTimeout;
        bool SkeletonFrontQueueBackpressureCheckMsgId;

        /////////////// WINDOW SETTINGS /////////////////////
        ui8 WindowCostChangeToRecalculatePercent;
        ui8 WindowMinLowWatermarkPercent;
        ui8 WindowMaxLowWatermarkPercent;
        ui8 WindowPercentThreshold;
        ui8 WindowCostChangeUntilFrozenPercent;
        ui8 WindowCostChangeUntilDeathPercent;
        TDuration WindowTimeout;

        ///////////// OTHER SETTINGS ////////////////////////
        ui32 MaxResponseSize;
        TDuration DskTrackerInterval;
        bool BarrierValidation;
        TDuration StatsUpdateInterval;
        bool EnableVDiskCooldownTimeout;
        TControlWrapper EnableVPatch = true;
        TControlWrapper SpaceReportPeriodSeconds = TControlWrapper(0, 0, 86400);
        bool UseActorSystemTimeInBSQueue = false;
        ui32 GroupSizeInUnits = 0;

        ///////////// BALANCING SETTINGS ////////////////////
        bool BalancingEnableSend = false;
        bool BalancingEnableDelete = false;
        TDuration BalancingJobGranularity;
        bool BalancingBalanceOnlyHugeBlobs = false;
        ui64 BalancingBatchSize = 0;
        ui64 BalancingMaxToSendPerEpoch = 0;
        ui64 BalancingMaxToDeletePerEpoch = 0;
        TDuration BalancingReadBatchTimeout;
        TDuration BalancingSendBatchTimeout;
        TDuration BalancingRequestBlobsOnMainTimeout;
        TDuration BalancingDeleteBatchTimeout;
        TDuration BalancingEpochTimeout;
        TDuration BalancingTimeToSleepIfNothingToDo;

        ///////////////// DEFRAG SETTINGS /////////////////
        TControlWrapper DefaultHugeGarbagePerMille = 300;
        TControlWrapper HugeDefragFreeSpaceBorderPerMille = 260;
        TControlWrapper MaxChunksToDefragInflight = 10;
        TControlWrapper GarbageThresholdToRunFullCompactionPerMille = 0;

        ///////////// COST METRICS SETTINGS ////////////////
        bool UseCostTracker = true;
        TCostMetricsParametersByMedia CostMetricsParametersByMedia;

        ///////////// THROTTLING SETTINGS //////////////////
        TControlWrapper ThrottlingDryRun;
        TControlWrapper ThrottlingMinLevel0SstCount;
        TControlWrapper ThrottlingMaxLevel0SstCount;
        TControlWrapper ThrottlingMinInplacedSizeHDD;
        TControlWrapper ThrottlingMaxInplacedSizeHDD;
        TControlWrapper ThrottlingMinInplacedSizeSSD;
        TControlWrapper ThrottlingMaxInplacedSizeSSD;
        TControlWrapper ThrottlingMinOccupancyPerMille;
        TControlWrapper ThrottlingMaxOccupancyPerMille;
        TControlWrapper ThrottlingMinLogChunkCount;
        TControlWrapper ThrottlingMaxLogChunkCount;

        ///////////// DEEP SCRUBBING ////////////////////////
        TControlWrapper EnableDeepScrubbing;

        ///////////// SYNC SETTINGS //////////////////
        TControlWrapper MaxInProgressSyncCount;
        TControlWrapper EnablePhantomFlagStorage;
        bool EnablePersistentPhantomFlagStorage = false;
        TControlWrapper PhantomFlagStorageLimit;
        TControlWrapper VolatilePhantomFlagStorageBlobSizeLimit;
        TControlWrapper EnableFreshSyncDataThrottling;
        // Read per batch, so either value is safe at any moment; the recovery log does not depend on it.
        TControlWrapper EnableFreshSyncDataAppendix;
        TControlWrapper EnableChecksumReadValidationOnVDisk;
        TControlWrapper EnableChecksumWriteValidationOnVDisk;
        // Build and check PDisk data sectors in VDisk actors (TFormatContext) instead of the PDisk threads.
        // Read per request, so either value is safe at any moment.
        TControlWrapper EnableVDiskSectorPreparation;

        ///////////// CHUNK Keeper //////////////////
        TControlWrapper EnableChunkKeeper;

        ///////////// FEATURE FLAGS ////////////////////////
        NKikimrConfig::TFeatureFlags FeatureFlags;

        TVDiskConfig(const TBaseInfo &baseInfo);

        bool ShouldCheckGroupConfig(const TBlobStorageGroupInfo& info, const TFeatureFlags& flags) const {
            return !BaseInfo.DonorMode && info.GetTopology().IsMirror3dc3x3()
                && flags.GetEnableVDiskGroupConfigPersistence();
        }

        bool ShouldPersistGroupConfig(const TBlobStorageGroupInfo& info, const TFeatureFlags& flags) const {
            return !BaseInfo.ReadOnly && ShouldCheckGroupConfig(info, flags);
        }
        void Merge(const NKikimrBlobStorage::TVDiskConfig &update);
    private:
        // setup default borders for huge blobs depending on device type
        void SetupHugeBytes();
    };

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // TAllVDiskKinds responsible for:
    // 1. All vdisk kinds config parsing
    // 2. Creates a corresponding VDisk config given its kind and specific parameters
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    class TAllVDiskKinds : public TThrRefBase {
    public:
        TAllVDiskKinds(const TString &prototext = TString());
        TAllVDiskKinds(const NKikimrBlobStorage::TAllVDiskKinds &proto);
        TIntrusivePtr<TVDiskConfig> MakeVDiskConfig(const TVDiskConfig::TBaseInfo &baseInfo);
        void Merge(const NKikimrBlobStorage::TAllVDiskKinds &allVDiskKinds);

    private:
        using EKind = NKikimrBlobStorage::TVDiskKind::EVDiskKind;
        using TKind = NKikimrBlobStorage::TVDiskKind;
        using TKindsMap = THashMap<EKind, const TKind *>;

        NKikimrBlobStorage::TAllVDiskKinds AllKindsConfig;
        TVDiskConfig VDiskMegaBaseConfig;
        TKindsMap KindsMap;

        void ParseConfig();
    };

} // NKikimr
