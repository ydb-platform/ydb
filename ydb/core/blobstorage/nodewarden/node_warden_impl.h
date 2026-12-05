#pragma once

#include "blobstorage_executor_pool_mapping.h"

#include <ydb/library/actors/core/invoke.h>

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/blobstorage/base/bridge_events.h>
#include <ydb/core/blobstorage/dsproxy/group_sessions.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_nodemon.h>
#include <ydb/core/blobstorage/dsproxy/mock/dsproxy_mock.h>
#include <ydb/core/blobstorage/incrhuge/incrhuge.h>
#include <ydb/core/blobstorage/syncer/syncer.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/protos/blob_depot_config.pb.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/core/util/backoff.h>

#include <library/cpp/openssl/crypto/sha.h>

#include <array>

namespace NKikimr::NBlobDepot {
    struct TS3BalancerEndpoint;
}

namespace NKikimr {
    struct TNodeWardenConfig;

    namespace NGroupSyncer {
        struct TSyncerDataStats;
    }
}

namespace NKikimr::NStorage {

    struct TEvNodeWardenReadMetadata;
    struct TEvNodeConfigInvokeOnRootResult;
    struct TEvNodeWardenQueryBaseConfig;
    struct TEvNodeWardenNotifyConfigMismatch;
    struct TEvNodeWardenWriteMetadata;
    struct TEvNodeWardenQueryCacheResult;
    struct TEvNodeWardenNotifySyncerFinished;
    struct TEvNodeWardenStandbyDirty;
    struct TEvNodeWardenRegisterBridgeProxy;
    struct TEvNodeWardenStandbySealed;
    struct TEvNodeWardenAcquireBlobDepotS3Router;
    struct TEvNodeWardenReleaseBlobDepotS3Router;

    constexpr ui32 ProxyConfigurationTimeoutMilliseconds = 200;
    constexpr TDuration BackoffMin = TDuration::MilliSeconds(20);
    constexpr TDuration BackoffMax = TDuration::Seconds(5);
    constexpr TDuration SlayRetryInitialDelay = TDuration::Seconds(5);
    constexpr const char *MockDevicesPath = "/Berkanavt/kikimr/testing/mock_devices.txt";
    constexpr const char *YamlConfigFileName = "config.yaml";
    constexpr const char *StorageConfigFileName = "storage.yaml";

    template<typename T, typename TPred>
    T *FindOrCreateProtoItem(google::protobuf::RepeatedPtrField<T> *collection, TPred&& pred) {
        for (int i = 0; i < collection->size(); ++i) {
            if (pred(collection->Get(i))) {
                return collection->Mutable(i);
            }
        }
        return collection->Add();
    }

    struct TPDiskKey {
        ui32 NodeId;
        ui32 PDiskId;

        TPDiskKey(ui32 nodeId, ui32 pdiskId)
            : NodeId(nodeId)
            , PDiskId(pdiskId)
        {}

        TPDiskKey(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk)
            : NodeId(pdisk.GetNodeID())
            , PDiskId(pdisk.GetPDiskID())
        {}

        size_t Hash() const {
            return MultiHash(NodeId, PDiskId);
        }

        friend bool operator <(const TPDiskKey& x, const TPDiskKey& y) {
            return std::make_tuple(x.NodeId, x.PDiskId) < std::make_tuple(y.NodeId, y.PDiskId);
        }

        friend bool operator ==(const TPDiskKey& x, const TPDiskKey& y) {
            return x.NodeId == y.NodeId && x.PDiskId == y.PDiskId;
        }

        TString ToString() const {
            return TStringBuilder() << '[' << NodeId << ':' << PDiskId << ']';
        }
    };

    struct TUnreportedMetricTag {};

    struct TPDiskRecord
        : TIntrusiveListItem<TPDiskRecord, TUnreportedMetricTag>
    {
        NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk Record;

        std::optional<NKikimrBlobStorage::TPDiskMetrics> PDiskMetrics;

        TReplQuoter::TPtr ReplPDiskReadQuoter;
        TReplQuoter::TPtr ReplPDiskWriteQuoter;

        struct TLifetimeToken {};
        const std::shared_ptr<TLifetimeToken> LifetimeToken = std::make_shared<TLifetimeToken>();
        ui32 RefCount = 0;
        bool Temporary = false;
        TMonotonic TemporaryIdleDeadline;
        ui64 StopCookie = 0;
        std::unique_ptr<IEventHandle> StopForward;
        ui32 ExpectedSlotCount = 0;
        ui32 SlotSizeInUnits = 0;
        ui64 ExpectedSlotSize = 0;
        TString PDiskConfigWarning;

        std::optional<ui64> ShredGenerationIssued;
        std::variant<std::monostate, ui64, TString> ShredState; // not issued, finished with generation, aborted
        THashMap<ui64, ui64> ShredCookies;

        TPDiskRecord(NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk record)
            : Record(std::move(record))
        {}
    };

    struct TDrivePathCounters {
        ::NMonitoring::TDynamicCounters::TCounterPtr BadSerialsRead;

        TDrivePathCounters(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters, const TString& path) {
            auto driveGroup = GetServiceCounters(counters, "pdisks")->GetSubgroup("path", path);

            BadSerialsRead = driveGroup->GetCounter("BadSerialsRead");
        }
    };

    class TNodeWarden : public TActorBootstrapped<TNodeWarden> {
        friend class TNodeWardenTestPeer;
        TIntrusivePtr<TNodeWardenConfig> Cfg;
        TIntrusivePtr<TDsProxyNodeMon> DsProxyNodeMon;
        TActorId DsProxyNodeMonActor;
        TIntrusivePtr<TDsProxyPerPoolCounters> DsProxyPerPoolCounters;

        // Counters for drives by drive path.
        TMap<TString, TDrivePathCounters> ByPathDriveCounters;

        // 1 if the last node warden cache file write failed, 0 otherwise (or no write attempted yet)
        ::NMonitoring::TDynamicCounters::TCounterPtr CacheFileWriteError;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        ui32 LocalNodeId; // NodeId for local node
        TActorId WhiteboardId;

        NKikimrBlobStorage::TNodeWardenServiceSet StaticServices; // these are obtained on start
        NKikimrBlobStorage::TNodeWardenServiceSet DynamicServices; // these are controlled by BSC

        std::map<TPDiskKey, TPDiskRecord> LocalPDisks;
        TBlobStorageExecutorPoolMapping PDiskToBlobStorageExecutorPool;
        TIntrusiveList<TPDiskRecord, TUnreportedMetricTag> PDisksWithUnreportedMetrics;
        std::map<ui64, ui32> PDiskRestartRequests;
        ui64 LastShredCookie = 0;
        THashMap<ui64, TPDiskKey> ShredInFlight;

        struct TPDiskByPathInfo {
            TPDiskKey RunningPDiskId; // currently running PDiskId
            std::optional<NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk> Pending; // pending
            bool Releasing = false; // RunningPDiskId is gone from LocalPDisks, but it is yet to free the device
            std::vector<std::unique_ptr<IEventHandle>> DelayedMetadataRequests; // to be handled upon release
        };
        THashMap<TString, TPDiskByPathInfo> PDiskByPath;
        THashMap<TString, TActorId> MetadataReadsInFlight;
        THashSet<ui32> PDisksWaitingToStart;
        ui64 NextPDiskStopCookie = 0;
        THashMap<ui64, TPDiskKey> PDisksStopping;
        THashMap<ui64, TString> PDiskPathsReleasing;

        ui64 LastScrubCookie = RandomNumber<ui64>();

        ui32 AvailDomainId;
        std::optional<TString> InstanceId; // instance ID of BS_CONTROLLER running this node
        TActorId PipeClientId;
        ui64 ControllerServiceSetGeneration = 0;
        ui64 LastConfirmedControllerServiceSetGeneration = 0;
        bool ControllerServicesDropped = false; // BSC has to resend disk services this node had to ignore

        ui64 NextConfigCookie = 1;
        std::unordered_map<ui64, std::function<void(TEvBlobStorage::TEvControllerConfigResponse*)>> ConfigInFlight;
        std::unordered_map<ui64, NKikimrBlobStorage::TEvControllerConfigRequest> UnfinishedRequests;

        TBackoffTimer ConfigSaveTimer{BackoffMin.MilliSeconds(), BackoffMax.MilliSeconds()};
        std::optional<NKikimrBlobStorage::TYamlConfig> YamlConfig;
        ui64 ExpectedSaveConfigCookie = 0;

        TVector<NPDisk::TDriveData> WorkingLocalDrives;

        NPDisk::TOwnerRound LocalPDiskInitOwnerRound = 1;

        bool IgnoreCache = false;

        bool EnableProxyMock = false;
        NKikimrBlobStorage::TMockDevicesConfig MockDevicesConfig;
        NKikimrBlobStorage::TInferPDiskSlotCountSettings InferPDiskSlotCountSettings;
        // blob_storage_config.vdisk_heap_allocator_num_leading_disks; unset is 0. Config notifications refresh it
        // and do not restart VDisks.
        ui32 VDiskHeapAllocatorNumLeadingDisks = 0;
        ui32 VDiskFreshLogoBlobBTreeNumLeadingDisks = 0;

        struct TEvPrivate {
            enum EEv {
                EvSendDiskMetrics = EventSpaceBegin(TEvents::ES_PRIVATE),
                EvUpdateStats,
                EvUpdateNodeDrives,
                EvReadCache,
                EvGetGroup,
                EvGroupPendingQueueTick,
                EvDereferencePDisk,
                EvSaveConfigResult,
                EvRetrySaveConfig,
                EvRetrySlay,
                EvRestartDrainReminder,
                EvCleanupTemporaryPDisk,
            };

            struct TEvRestartDrainReminder : TEventLocal<TEvRestartDrainReminder, EvRestartDrainReminder> {
                ui32 PDiskId;
                ui64 Generation;
                TEvRestartDrainReminder(ui32 pdiskId, ui64 generation)
                    : PDiskId(pdiskId), Generation(generation) {}
            };
            struct TEvSendDiskMetrics : TEventLocal<TEvSendDiskMetrics, EvSendDiskMetrics> {};
            struct TEvUpdateStats : TEventLocal<TEvUpdateStats, EvUpdateStats> {};
            struct TEvUpdateNodeDrives : TEventLocal<TEvUpdateNodeDrives, EvUpdateNodeDrives> {};

            struct TEvDereferencePDisk : TEventLocal<TEvDereferencePDisk, EvDereferencePDisk> {
                TPDiskKey PDiskKey;
                std::weak_ptr<TPDiskRecord::TLifetimeToken> PDiskLifetime;
                std::optional<TString> ReadPath;
                std::unique_ptr<IEventHandle> Forward;

                TEvDereferencePDisk(TPDiskKey pdiskKey, std::weak_ptr<TPDiskRecord::TLifetimeToken> pdiskLifetime,
                        std::optional<TString> readPath = {},
                        std::unique_ptr<IEventHandle> forward = {})
                    : PDiskKey(pdiskKey)
                    , PDiskLifetime(std::move(pdiskLifetime))
                    , ReadPath(std::move(readPath))
                    , Forward(std::move(forward))
                {}
            };

            struct TEvCleanupTemporaryPDisk : TEventLocal<TEvCleanupTemporaryPDisk, EvCleanupTemporaryPDisk> {
                TPDiskKey PDiskKey;
                std::weak_ptr<TPDiskRecord::TLifetimeToken> PDiskLifetime;

                TEvCleanupTemporaryPDisk(TPDiskKey pdiskKey,
                        std::weak_ptr<TPDiskRecord::TLifetimeToken> pdiskLifetime)
                    : PDiskKey(pdiskKey)
                    , PDiskLifetime(std::move(pdiskLifetime))
                {}
            };

            struct TEvRetrySaveConfig : TEventLocal<TEvRetrySaveConfig, EvRetrySaveConfig> {
                std::optional<TString> MainYaml;
                ui64 MainYamlVersion;
                std::optional<TString> StorageYaml;
                std::optional<ui64> StorageYamlVersion;

                TEvRetrySaveConfig(std::optional<TString> mainYaml, ui64 mainYamlVersion, std::optional<TString> storageYaml,
                        std::optional<ui64> storageYamlVersion)
                    : MainYaml(std::move(mainYaml))
                    , MainYamlVersion(mainYamlVersion)
                    , StorageYaml(std::move(storageYaml))
                    , StorageYamlVersion(storageYamlVersion)
                {}
            };

            struct TEvRetrySlay : TEventLocal<TEvRetrySlay, EvRetrySlay> {
                enum class EReason {
                    UNCONFIRMED,
                    NOTREADY,
                };

                ui32 NodeId;
                ui32 PDiskId;
                ui32 VDiskSlotId;
                ui64 Round;
                EReason Reason;

                TEvRetrySlay(ui32 nodeId, ui32 pdiskId, ui32 vdiskSlotId, ui64 round, EReason reason)
                    : NodeId(nodeId)
                    , PDiskId(pdiskId)
                    , VDiskSlotId(vdiskSlotId)
                    , Round(round)
                    , Reason(reason)
                {}
            };
        };

        TControlWrapper EnablePutBatching;
        TControlWrapper EnableVPatch;

        TControlWrapper EnableLocalSyncLogDataCutting;
        TControlWrapper EnableSyncLogChunkCompressionHDD;
        TControlWrapper EnableSyncLogChunkCompressionSSD;
        TControlWrapper MaxSyncLogChunksInFlightHDD;
        TControlWrapper MaxSyncLogChunksInFlightSSD;
        TControlWrapper SyncLogMaxDiskAmount;
        TControlWrapper SyncLogMaxMemAmount;
        TControlWrapper DefaultHugeGarbagePerMille;
        TControlWrapper HugeDefragFreeSpaceBorderPerMille;
        TControlWrapper MaxChunksToDefragInflight;
        TControlWrapper FreshCompMaxInFlightWrites;
        TControlWrapper FreshCompMaxInFlightReads;
        TControlWrapper HullCompFreeSpaceThresholdPerMille;
        TControlWrapper HullCompEmergencyMaxSsts;
        TControlWrapper HullCompEmergencyChunkReserve;
        TControlWrapper HullCompEmergencyEnableAtColor;
        TControlWrapper HullCompMaxInFlightWrites;
        TControlWrapper HullCompMaxInFlightReads;
        TControlWrapper HullCompFullCompPeriodSec;
        TControlWrapper HullCompThrottlerBytesRate;
        TControlWrapper GarbageThresholdToRunFullCompactionPerMille;
        TControlWrapper DefragThrottlerBytesRate;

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

        TControlWrapper MaxInProgressStartupDataSyncCount;
        TControlWrapper MaxInProgressStartupDataSyncPerPDiskCount;
        TControlWrapper MaxInProgressLocalRecoveryCount;
        TControlWrapper MaxInProgressLocalRecoveryPerPDiskCount;
        TControlWrapper MaxInProgressSyncCount;
        TControlWrapper EnablePhantomFlagStorage;
        TControlWrapper EnablePersistentPhantomFlagStorage;
        TControlWrapper PhantomFlagStorageLimitPerVDiskBytes;
        TControlWrapper VolatilePhantomFlagStorageBlobSizeLimitBytes;
        TControlWrapper EnableChecksumReadValidationOnVDisk;
        TControlWrapper EnableChecksumWriteValidationOnVDisk;
        TControlWrapper EnableVDiskSectorPreparation;

        TControlWrapper EnableChunkKeeper;
        TControlWrapper SpaceReportPeriodSeconds;

        TControlWrapper MaxCommonLogChunksHDD;
        TControlWrapper MaxCommonLogChunksSSD;
        TControlWrapper CommonStaticLogChunks;
        TControlWrapper MaxActiveCompactionsPerPDisk;

        struct TReplPDiskRate {
            ui64 ReadBytesPerSecond;
            ui64 WriteBytesPerSecond;
        };

        ui64 ReplTotalRequestBytesPerSecond = 0;
        ui64 ReplTotalResponseBytesPerSecond = 0;
        THashMap<NPDisk::EDeviceType, TReplPDiskRate> ReplPDiskRates;

        TReplQuoter::TPtr ReplNodeRequestQuoter;
        TReplQuoter::TPtr ReplNodeResponseQuoter;

        TCostMetricsParametersByMedia CostMetricsParametersByMedia;

        class TPDiskMetadataInteractionActor;

        TControlWrapper SlowDiskThreshold;
        TControlWrapper SlowDiskThresholdHDD;
        TControlWrapper SlowDiskThresholdSSD;

        TControlWrapper PredictedDelayMultiplier;
        TControlWrapper PredictedDelayMultiplierHDD;
        TControlWrapper PredictedDelayMultiplierSSD;

        TControlWrapper MaxNumOfSlowDisks;
        TControlWrapper MaxNumOfSlowDisksHDD;
        TControlWrapper MaxNumOfSlowDisksSSD;

        TControlWrapper LongRequestThresholdMs;
        TControlWrapper ReportingControllerBucketSize;
        TControlWrapper ReportingControllerLeakDurationMs;
        TControlWrapper ReportingControllerLeakRate;
        TControlWrapper MaxPutTimeoutSeconds;
        TControlWrapper DormantTimeoutMinutes;
        TControlWrapper EnableChecksumCalcAndValidationOnDsProxy;

        TControlWrapper EnableDeepScrubbing;

        TControlWrapper EnableFreshSyncDataThrottling;

        // retro-tracing controls
        TControlWrapper EnableStorageRetroTraceGeneration;
        TControlWrapper EnableStorageRetroTraceCollectionSlowRequests;

        TControlWrapper UseFixedVDiskSlotSize{0, 0, 1};
        bool UseFixedVDiskSlotSizeCached = false;

    public:
        struct TGroupRecord;

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::NODE_WARDEN;
        }

        TNodeWarden(const TIntrusivePtr<TNodeWardenConfig> &cfg);

        NPDisk::TOwnerRound NextLocalPDiskInitOwnerRound() {
            LocalPDiskInitOwnerRound++;
            return LocalPDiskInitOwnerRound;
        }

        TIntrusivePtr<TPDiskConfig> CreatePDiskConfig(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk,
            TString *configWarning = nullptr);
        static void InferPDiskSlotCount(TIntrusivePtr<TPDiskConfig> pdiskConfig, ui64 driveSize,
            ui64 unitSizeInBytes, ui32 maxSlots, bool useFixedVDiskSlotSize = false);
        void UpdateBlobStorageExecutorPoolMapping();
        // Engaged when the PDisk placement feature is enabled; disengaged means "no
        // assignment" and callers register actors on the System pool without pinning.
        std::optional<ui32> GetBlobStorageExecutorPoolId(ui32 pdiskId);
        void ApplyBlobStorageExecutorPoolAffinity(const TIntrusivePtr<TPDiskConfig>& pdiskConfig,
            std::optional<ui32> blobStorageExecutorPoolId);
        void StartLocalPDisk(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk, bool temporary);
        void AskBSCToRestartPDisk(ui32 pdiskId, bool ignoreDegradedGroups, ui64 requestCookie);
        void OnPDiskRestartFinished(ui32 pdiskId, NKikimrProto::EReplyStatus status);
        void DestroyLocalPDisk(ui32 pdiskId);
        void FinishDestroyLocalPDisk(ui32 pdiskId);
        bool FinishReleasePDiskPath(ui64 cookie);
        template<typename TEventPtr>
        bool DelayMetadataRequestOnReleasingPath(const TString& path, TEventPtr& ev);
        void StartPendingPDisk(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pending);
        void Handle(TEvents::TEvPoisonTaken::TPtr ev);

        void DoRestartLocalPDisk(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& pdisk);
        void OnUnableToRestartPDisk(ui32 pdiskId, TString error);
        void ApplyServiceSetPDisks(const NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet);

        using TServiceSetPDisk = NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk;

        void MergeServiceSetPDisks(NProtoBuf::RepeatedPtrField<TServiceSetPDisk> *to,
            const NProtoBuf::RepeatedPtrField<TServiceSetPDisk>& from, TVector<TServiceSetPDisk>& pdisksToRestart);

        void ApplyServiceSetPDisks();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // VDisks

        void ApplyServiceSet(const NKikimrBlobStorage::TNodeWardenServiceSet &serviceSet,
            bool isStatic, bool comprehensive, const char *origin);
        void ApplyControllerServiceSet(const NKikimrBlobStorage::TNodeWardenServiceSet &serviceSet, bool comprehensive);
        void ApplyCachedServiceSet(NKikimrBlobStorage::TNodeWardenServiceSet serviceSet);
        void RetireConflictingDynamicPDisks(bool isStatic);
        bool CanConnectToController() const;
        void PruneLocalVDisks(const NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet, bool isStatic);

        void ConfigureLocalProxy(TIntrusivePtr<TBlobStorageGroupInfo> bsInfo);
        TActorId StartEjectedProxy(ui32 groupId);
        void StartInvalidGroupProxy();
        void StopInvalidGroupProxy();
        void StartLocalProxy(ui32 groupId);
        void StartVirtualGroupAgent(ui32 groupId);
        void StartRequestReportingThrottler();

        /**
         * Removes drives with bad serial numbers and reports them to monitoring.
         *
         * This method scans a vector of drive data and checks for drives with bad serial numbers.
         * Drives with bad serial numbers are removed from the vector and reported to the monitoring.
         *
         * @param drives A vector of data representing disk drives.
         * @param details A string stream with details about drives.
         */
        void RemoveDrivesWithBadSerialsAndReport(TVector<NPDisk::TDriveData>& drives, TStringStream& details);
        TVector<NPDisk::TDriveData> ListLocalDrives();

        TVector<TString> DrivePathCounterKeys() const {
            TVector<TString> keys;

            for (const auto& [key, _] : ByPathDriveCounters) {
                keys.push_back(key);
            }

            return keys;
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Pipe management

        void SendToController(std::unique_ptr<IEventBase> ev, ui64 cookie = 0, TActorId sender = {});

        void EstablishPipe();

        void Handle(TEvTabletPipe::TEvClientConnected::TPtr ev);
        void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr ev);
        void OnPipeError();

        void SendRegisterNode();
        void SendInitialGroupRequests();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Database space state relay: local actors subscribe here, the node warden keeps one subscription per database
        // at BS_CONTROLLER and fans its notifications out

        struct TDatabaseSpaceSubscription {
            THashSet<TActorId> Subscribers;
            std::optional<NKikimrBlobStorage::TEvControllerDatabaseSpaceState> Last; // last state got from BSC
        };

        std::map<TPathId, TDatabaseSpaceSubscription> DatabaseSpaceSubscriptions; // database's domain key -> subscription
        TActorId RegisteredController; // BSC that confirmed registration over the current pipe

        void OnRegisteredAtController(TActorId controller);
        void Handle(TEvBlobStorage::TEvControllerSubscribeDatabaseSpace::TPtr ev);
        void Handle(TEvBlobStorage::TEvControllerDatabaseSpaceState::TPtr ev);
        void Handle(TEvents::TEvUndelivered::TPtr ev);
        void RemoveDatabaseSpaceSubscriber(const TActorId& subscriber, TPathId scope,
            NKikimrBlobStorage::TEvControllerSubscribeDatabaseSpace *request);
        void SendDatabaseSpaceRequest(std::unique_ptr<TEvBlobStorage::TEvControllerSubscribeDatabaseSpace> request);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Actor methods
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void PassAway() override;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Group statistics reporting
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        struct TAggregatorInfo {
            ui32 GroupId;
            TGroupStat Stat;
        };

        TSet<TActorId> RunningVDiskServiceIds;
        TMap<TActorId, TAggregatorInfo> PerAggregatorInfo;

        void ReportLatencies();
        void Handle(TEvGroupStatReport::TPtr ev);
        void StartAggregator(const TActorId& vdiskServiceId, ui32 groupId, ui32 actorPoolId);
        void StopAggregator(const TActorId& vdiskServiceId);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // VDisk management code
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        struct TVSlotId {
            const ui32 NodeId;
            const ui32 PDiskId;
            const ui32 VDiskSlotId;

            TVSlotId(ui32 nodeId, ui32 pdiskId, ui32 vdiskSlotId)
                : NodeId(nodeId)
                , PDiskId(pdiskId)
                , VDiskSlotId(vdiskSlotId)
            {}

            TVSlotId(const NKikimrBlobStorage::TVDiskLocation& proto)
                : TVSlotId(proto.GetNodeID(), proto.GetPDiskID(), proto.GetVDiskSlotID())
            {}

            TVSlotId(const NKikimrBlobStorage::TVSlotId& proto)
                : TVSlotId(proto.GetNodeId(), proto.GetPDiskId(), proto.GetVSlotId())
            {}

            TActorId GetVDiskServiceId() const {
                return MakeBlobStorageVDiskID(NodeId, PDiskId, VDiskSlotId);
            }

            void Serialize(NKikimrBlobStorage::TVSlotId *proto) const {
                proto->SetNodeId(NodeId);
                proto->SetPDiskId(PDiskId);
                proto->SetVSlotId(VDiskSlotId);
            }

            auto AsTuple() const { return std::make_tuple(NodeId, PDiskId, VDiskSlotId); }
            friend bool operator <(const TVSlotId& x, const TVSlotId& y) { return x.AsTuple() < y.AsTuple(); }
            friend bool operator <=(const TVSlotId& x, const TVSlotId& y) { return x.AsTuple() <= y.AsTuple(); }
            friend bool operator ==(const TVSlotId& x, const TVSlotId& y) { return x.AsTuple() == y.AsTuple(); }
        };

        struct TGroupRelationTag {};

        struct TVDiskRecord
            : TIntrusiveListItem<TVDiskRecord, TGroupRelationTag>
            , TIntrusiveListItem<TVDiskRecord, TUnreportedMetricTag>
        {
            // Configuration of VDisk never changes since VDisk is created. The only possible actions are:
            // 1. Wiping the disk.
            // 2. Incrementing generation.
            // 3. Becoming a donor.
            // 4. Deleting disk.
            NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk Config;

            // Runtime configuration of VDisk.
            struct TRuntimeData {
                TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
                TActorId ActorId;
                TActorId ServiceId;
                ui32 OrderNumber;
                bool DonorMode;
                bool ReadOnly;
                bool DDisk;
            };
            std::optional<TRuntimeData> RuntimeData;
            bool ShutdownPending = false;
            TActorId ShutdownActorId;
            bool RestartAfterShutdown = false;

            // Last VDiskId reported to Node Whiteboard.
            std::optional<TVDiskID> WhiteboardVDiskId;
            ui64 WhiteboardInstanceGuid;

            NKikimrBlobStorage::EVDiskStatus Status = NKikimrBlobStorage::EVDiskStatus::INIT_PENDING;
            bool OnlyPhantomsRemain = false;
            std::optional<NKikimrBlobStorage::EVDiskStatus> ReportedVDiskStatus; // last reported to BSC
            std::optional<bool> ReportedOnlyPhantomsRemain;

            enum EScrubState : ui32 {
                IDLE,
                QUERY_START_QUANTUM,
                IN_PROGRESS,
                QUANTUM_FINISHED,
                QUANTUM_FINISHED_AND_WAITING_FOR_NEXT_ONE,
            } ScrubState = EScrubState::IDLE;

            NKikimrBlobStorage::TEvControllerScrubQuantumFinished QuantumFinished; // message to be sent
            ui64 ScrubCookie = 0; // cookie used to match QueryStartQuantum requests with StartQuantum responses
            ui64 ScrubCookieForController = 0; // cookie used to communicate with BS_CONTROLLER

            std::optional<NKikimrBlobStorage::TVDiskMetrics> VDiskMetrics;
            ui64 LastSpaceSequence = 0; // VDiskSpaceSequence of the last applied space color report of the VDisk

            // this flag is only used to cooperate between PDisk and VDisk code while processing service set update;
            // it should never escape the ApplyServiceSet() function
            bool UnderlyingPDiskDestroyed = false;

            ui32 GetGroupId() const {
                return Config.GetVDiskID().GetGroupID();
            }

            TVSlotId GetVSlotId() const {
                const auto& loc = Config.GetVDiskLocation();
                return {loc.GetNodeID(), loc.GetPDiskID(), loc.GetVDiskSlotID()};
            }

            TVDiskID GetVDiskId() const {
                const auto& vdiskId = VDiskIDFromVDiskID(Config.GetVDiskID());
                const ui32 generation = RuntimeData
                    ? RuntimeData->GroupInfo->GroupGeneration
                    : vdiskId.GroupGeneration;
                return TVDiskID(vdiskId.GroupID, generation, vdiskId);
            }

            TActorId GetVDiskServiceId() const {
                return GetVSlotId().GetVDiskServiceId();
            }
        };

        std::map<TVSlotId, TVDiskRecord> LocalVDisks;
        THashMap<TActorId, TVSlotId> VDiskIdByActor;
        enum class ESlayAction {
            WIPE,
            DESTROY,
        };

        struct TSlayInFlight {
            TVDiskID VDiskId;
            ESlayAction Action;
            ui64 Round = 0;
            TDuration RetryDelay = SlayRetryInitialDelay;
        };

        std::map<TVSlotId, TSlayInFlight> SlayInFlight;
        // PDiskId -> is another restart required after the current restart.
        struct TPDiskRestart {
            enum class EPhase { WaitingForDDisks, RestartSent };
            EPhase Phase = EPhase::WaitingForDDisks;
            bool RequiresAnotherRestart = false;
            ui64 Generation = 0;
            THashSet<TActorId> WaitingFor;
        };
        std::unordered_map<ui32, TPDiskRestart> PDiskRestartInFlight;
        // Survives poison and slot deletion until the concrete actor reports Gone.
        THashMap<TActorId, TVSlotId> DDiskActors;
        ui64 NextPDiskRestartGeneration = 0;
        void TrySendPDiskRestart(ui32 pdiskId);
        void Handle(TEvPrivate::TEvRestartDrainReminder::TPtr ev);
        TIntrusiveList<TVDiskRecord, TUnreportedMetricTag> VDisksWithUnreportedMetrics;

        template<typename TPredicate>
        void RetireLocalVDisksIf(TPredicate&& predicate);
        void DestroyLocalVDisk(TVDiskRecord& vdisk);
        void PoisonLocalVDisk(TVDiskRecord& vdisk);
        void StartLocalVDiskActor(TVDiskRecord& vdisk);
        void HandleGone(STATEFN_SIG);
        void ApplyServiceSetVDisks(const NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet, bool isStatic);

        // process VDisk configuration
        void ApplyLocalVDiskInfo(const NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk& vdisk);

        void Slay(TVDiskRecord& vdisk, ESlayAction action);
        void IssueSlay(const TVSlotId& vslotId, TSlayInFlight& slay);

        void UpdateGroupInfoForDisk(TVDiskRecord& vdisk, const TIntrusivePtr<TBlobStorageGroupInfo>& newInfo);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Sync operation queue
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        std::queue<std::unique_ptr<IActor>> SyncOpQ;
        TActorId SyncActorId;

        void InvokeSyncOp(std::unique_ptr<IActor> actor);
        void Handle(TEvents::TEvInvokeResult::TPtr ev);
        void EnqueueSyncOp(std::function<std::function<void()>(const TActorContext&)> callback);

        using TWrappedCacheOp = std::function<std::function<void()>(NKikimrBlobStorage::TNodeWardenServiceSet*)>;
        static bool ParseCache(const TString& data, NKikimrBlobStorage::TNodeWardenCache& cache);
        std::function<std::function<void()>(const TActorContext&)> WrapCacheOp(TWrappedCacheOp operation);

        TWrappedCacheOp UpdateGroupInCache(const NKikimrBlobStorage::TGroupInfo& group);
        TWrappedCacheOp UpdateServiceSet(const NKikimrBlobStorage::TNodeWardenServiceSet& newServices, bool comprehensive,
            std::function<void()> tail);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // NW group handling code
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        enum class EGroupInfoOrigin {
            BSC,
            GROUP_RESOLVER,
            DSPROXY,
            VDISK,
        };

        struct TGroupRecord {
            TIntrusivePtr<TBlobStorageGroupInfo> Info; // current group info
            ui32 MaxKnownGeneration = 0; // maximum seen generation
            std::optional<NKikimrBlobStorage::TGroupInfo> Group; // group info as a protobuf
            NKikimrBlobStorage::TGroupInfo EncryptionParams; // latest encryption parameters; set only when encryption enabled; overlay in respect to Group
            TActorId ProxyId; // actor id of running DS proxy or agent
            bool MustSubscribe = false; // keep RegisterNode subscription for this group even when proxy is not running
            bool AgentProxy = false; // was the group started as an BlobDepot agent proxy?
            bool InlinePileProxy = false; // is the bridge proxy put in front of the DS proxy of the inline pile?
            bool GetGroupRequestPending = false; // if true, then we are waiting for GetGroup response for this group
            bool ProposeRequestPending = false; // if true, then we have sent ProposeKey request and waiting for the group
            TActorId GroupResolver; // resolver actor id
            TIntrusiveList<TVDiskRecord, TGroupRelationTag> VDisksOfGroup;
            TNodeLayoutInfoPtr NodeLayoutInfo;
        };

        std::unordered_map<ui32, TGroupRecord> Groups;
        std::unordered_set<ui32> EjectedGroups;
        std::unordered_set<ui32> StaticGroupIds; // static groups of the last static service set
        using TGroupPendingQueue = THashMap<ui32, std::deque<std::tuple<TMonotonic, std::unique_ptr<IEventHandle>>>>;
        TGroupPendingQueue GroupPendingQueue;
        std::set<std::tuple<TMonotonic, TGroupPendingQueue::value_type*>> TimeoutToQueue;
        THashMap<ui32, TNodeLocation> NodeLocationMap;

        // this function returns group info if possible, or otherwise starts requesting group info and/or proposing key
        // if needed
        TIntrusivePtr<TBlobStorageGroupInfo> NeedGroupInfo(ui32 groupId);

        // check if a proxy exists for a given group
        bool HasGroupProxy(ui32 groupId) const;

        // propose group key
        void ProposeKey(ui32 groupId, const TEncryptionKey& mainKey, const NKikimrBlobStorage::TGroupInfo& encryptionParams);

        // get encryption key for the group
        TEncryptionKey& GetGroupMainKey(ui32 groupId);

        // Returns whether local syncers changed and their gauges need to be refreshed after the batch.
        [[nodiscard]] bool ApplyGroupInfo(ui32 groupId, ui32 generation, const NKikimrBlobStorage::TGroupInfo *newGroup,
            bool fromController, bool fromResolver);

        // issue GetGroup request to BSC/GroupResolver actor
        void RequestGroupConfig(ui32 groupId, TGroupRecord& group);

        // process group information from the configuration message; static groups missing in the comprehensive static
        // service set are ejected (they go away along with the pile being removed, their ids are never reused)
        void ApplyGroupInfoFromServiceSet(const NKikimrBlobStorage::TNodeWardenServiceSet& serviceSet, bool isStatic,
            bool comprehensive);

        // stop the proxy and local VDisks of the group that has been destroyed and forget the group
        void EjectGroup(ui32 groupId);

        // process group information obtained by one of managed entities
        void Handle(TEvBlobStorage::TEvUpdateGroupInfo::TPtr ev);

        void Handle(TAutoPtr<TEventHandle<TEvNodeWardenQueryCacheResult>> ev);

        void HandleGetGroup(TAutoPtr<IEventHandle> ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        std::map<TActorId, std::deque<std::unique_ptr<IEventHandle>>> PendingMessageQ;

        void RegisterPendingActor(const TActorId& actorId);
        void EnqueuePendingMessage(TAutoPtr<IEventHandle> ev);
        void IssuePendingMessages(const TActorId& actorId);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // BlobDepot S3 router lifecycle (one router actor per BlobDepot tablet on the node).
        // The router is created lazily on the first acquire and destroyed when the last
        // consumer (tablet or agent) releases it.

        ui64 NextBackupCredentialCookie = 0;
        struct TBlobDepotS3RouterRec {
            ui32 GroupId = 0;
            ui64 CredentialCookie = 0;
            TActorId Router;
            ui32 Generation = 0;
            NKikimrBlobDepot::TS3BackendSettings Settings;
            std::shared_ptr<NBlobDepot::TS3BalancerEndpoint> LastEndpoint;
            THashMap<TActorId, ui32> Consumers;
        };
        THashMap<ui64 /*tabletId*/, TBlobDepotS3RouterRec> BlobDepotS3Routers;

        struct TS3EndpointHandoff {
            ui64 TabletId;
            ui32 Generation;
            TMonotonic Expires;
            NOpenSsl::NSha256::TDigest Route;
            TString Host;
            ui16 Port;
        };
        std::deque<TS3EndpointHandoff> S3EndpointHandoffs; // ordered by expiration
        void ExpireS3EndpointHandoffs();

        void Handle(TAutoPtr<TEventHandle<TEvNodeWardenAcquireBlobDepotS3Router>> ev);
        void Handle(TAutoPtr<TEventHandle<TEvNodeWardenReleaseBlobDepotS3Router>> ev);
        void TerminateBlobDepotS3Routers();
        void RequestBackupCredentials(ui64 tabletId, TBlobDepotS3RouterRec& rec);
        void Handle(TEvBlobStorage::TEvControllerBackupCredentials::TPtr ev);
        void Handle(TEvBlobStorage::TEvControllerBackupCredentialsChanged::TPtr ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        void Bootstrap();
        void HandleReadCache();
        void Handle(TEvInterconnect::TEvNodeInfo::TPtr ev);
        void Handle(TEvInterconnect::TEvNodesInfo::TPtr ev);
        void Handle(NPDisk::TEvSlayResult::TPtr ev);
        void Handle(NPDisk::TEvShredPDiskResult::TPtr ev);
        void Handle(NPDisk::TEvShredPDisk::TPtr ev);
        void Handle(NPDisk::TEvChangeExpectedSlotCountResult::TPtr ev);
        void ProcessShredStatus(ui64 cookie, ui64 generation, std::optional<TString> error);

        void PersistConfig(std::optional<TString> mainYaml, ui64 mainYamlVersion, std::optional<TString> storageYaml,
            std::optional<ui64> storageYamlVersion);
        void LoadConfigVersion();

        void Handle(TEvRegisterPDiskLoadActor::TPtr ev);
        void Handle(TEvBlobStorage::TEvControllerNodeServiceSetUpdate::TPtr ev);

        void SendDropDonorQuery(ui32 nodeId, ui32 pdiskId, ui32 vslotId, const TVDiskID& vdiskId, TDuration backoff = {});

        void SendVDiskReport(TVSlotId vslotId, const TVDiskID& vdiskId,
            NKikimrBlobStorage::TEvControllerNodeReport::EVDiskPhase phase, TDuration backoff = {});

        void SendPDiskReport(ui32 pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::EPDiskPhase phase,
                std::variant<std::monostate, ui64, TString> shredState = {});

        void Handle(TEvBlobStorage::TEvControllerUpdateDiskStatus::TPtr ev);
        void Handle(TEvBlobStorage::TEvControllerGroupMetricsExchange::TPtr ev);
        void Handle(TEvPrivate::TEvSendDiskMetrics::TPtr&);
        void Handle(TEvPrivate::TEvUpdateNodeDrives ::TPtr&);
        void Handle(TEvPrivate::TEvRetrySaveConfig::TPtr&);
        void Handle(TEvPrivate::TEvRetrySlay::TPtr&);
        void Handle(TEvPrivate::TEvUpdateStats::TPtr&);

        void Handle(NMon::TEvHttpInfo::TPtr&);
        void RenderJsonGroupInfo(IOutputStream& out, const std::set<ui32>& groupIds);
        void RenderWholePage(IOutputStream&);
        void RenderLocalDrives(IOutputStream&);
        void RenderDSProxies(IOutputStream& out);

        void SendDiskMetrics(bool reportMetrics);
        static void SetCurrentVDiskId(const TVDiskRecord& vdisk, NKikimrBlobStorage::TVDiskMetrics *metrics);
        void UpdatePDiskSettings();
        void Handle(TEvStatusUpdate::TPtr ev);

        void Handle(TEvBlobStorage::TEvDropDonor::TPtr ev);
        void Handle(TEvBlobStorage::TEvAskRestartVDisk::TPtr ev);
        void Handle(TEvBlobStorage::TEvAskWardenRestartPDisk::TPtr ev);
        void Handle(TEvBlobStorage::TEvNotifyWardenPDiskRestarted::TPtr ev);
        void Handle(TEvBlobStorage::TEvControllerConfigRequest::TPtr ev);
        void Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr ev);
        void SendUnfinishedRequests();

        void FillInVDiskStatus(google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TVDiskStatus> *pb, bool initial);

        void HandleForwarded(TAutoPtr<::NActors::IEventHandle> &ev);
        void HandleGroupPendingQueueTick();
        void HandleIncrHugeInit(NIncrHuge::TEvIncrHugeInit::TPtr ev);

        void Handle(TEvBlobStorage::TEvControllerScrubQueryStartQuantum::TPtr ev); // from VDisk
        void Handle(TEvBlobStorage::TEvControllerScrubStartQuantum::TPtr ev); // from BSC
        void Handle(TEvBlobStorage::TEvControllerScrubQuantumFinished::TPtr ev); // from VDisk
        void SendScrubRequests();

        void Handle(NNodeWhiteboard::TEvWhiteboard::TEvBSGroupStateUpdate::TPtr ev);

        void Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr ev);
        void Handle(NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionResponse::TPtr ev);
        void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr ev);
        void ApplyReplBrokerConfig(const NKikimrBlobStorage::TNodeWardenServiceSet::TReplBrokerConfig& config);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Group syncer operation

        struct TWorkingSyncer {
            const TGroupId BridgeProxyGroupId;
            ui32 BridgeProxyGroupGeneration;
            ui32 PendingBridgeProxyGroupGeneration = 0;
            const TGroupId SourceGroupId;
            const TGroupId TargetGroupId;
            const bool Reconcile = false;
            const bool Thorough = false;
            const ui64 AssignmentId = 0; // the attempt BSC has made, its result is reported with it
            TActorId ActorId;
            bool Finished = false;
            std::optional<TString> ErrorReason;
            ui32 NumStart = 0;
            ui32 NumStop = 0;
            ui32 NumFinishOK = 0;
            ui32 NumFinishError = 0;
            std::optional<TString> LastErrorReason;
            std::shared_ptr<NGroupSyncer::TSyncerDataStats> SyncerDataStats;

            ui64 ReportedBytesDone = 0;
            ui64 ReportedBytesTotal = 0;
            ui64 ReportedBytesError = 0;
            ui64 ReportedBlobsDone = 0;
            ui64 ReportedBlobsTotal = 0;
            ui64 ReportedBlobsError = 0;
            ui64 ReportedScannedItems = 0;
            ui64 ReportedBytesToCopy = 0;
            ui64 ReportedBytesCopied = 0;
            bool ReportedScanFinished = false;
            // a new run starts from zero, while BSC may still have the values of the previous one, so all of them go
            bool ForceProgressReport = false;

            friend std::strong_ordering operator <=>(const TWorkingSyncer& x, const TWorkingSyncer& y) {
                return std::tie(x.BridgeProxyGroupId, x.SourceGroupId, x.TargetGroupId, x.Reconcile, x.Thorough,
                        x.AssignmentId) <=>
                    std::tie(y.BridgeProxyGroupId, y.SourceGroupId, y.TargetGroupId, y.Reconcile, y.Thorough,
                        y.AssignmentId);
            }
        };

        std::set<TWorkingSyncer> WorkingSyncers;
        struct TBridgeSyncNodeCounters {
            using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;
            struct TModeCounters {
                TCounterPtr Running;
                TCounterPtr WaitingForConfig;
                TCounterPtr NodeActive;
            };
            std::array<TModeCounters, 2> Modes;
            TCounterPtr AnyNodeActive;
            TCounterPtr RateLimit;

            explicit TBridgeSyncNodeCounters(const ::NMonitoring::TDynamicCounterPtr& root);
        };
        std::optional<TBridgeSyncNodeCounters> BridgeSyncNodeCounters;

        // the parts of HOT_STANDBY piles the local bridge proxies have found missing a write, reported to BSC along
        // with the syncer progress; the value tells whether a blob write may have been lost
        THashMap<TGroupId, bool> StandbyDirty;

        // the bridge proxies running on this node by the group they serve, and the seals of the parts promoted from
        // HOT_STANDBY being waited for from them (by cookie); a proxy registering while the seal is in progress gets it
        // too
        THashMap<TGroupId, THashMap<TActorId, bool>> BridgeProxies; // value is subscription to physical read layouts
        void SendBridgeReadLayouts(TGroupId groupId, bool resolveMissing = false);
        struct TStandbySealInProgress {
            TGroupId BridgeProxyGroupId;
            ui32 BridgeProxyGroupGeneration;
            TGroupId TargetGroupId;
            ui64 SealId;
            bool Flush = false;
            THashSet<TActorId> ProxiesPending;
        };
        THashMap<ui64, TStandbySealInProgress> StandbySealsInProgress;
        ui64 LastStandbySealCookie = 0;
        std::vector<std::tuple<TGroupId, ui64>> StandbySealed; // the seals to report to BSC

        TReplQuoter::TPtr SyncRateQuoter;
        ui64 SyncRateConfigLimit = 0; // BridgeSyncRateBytesPerSecond, 0 means no limit
        ui64 SyncRateControllerLimit = 0; // the share of the node in the limit for the cluster, 0 means no limit
        ui32 ControllerGeneration = 0; // the newest tablet generation of BSC that has told the node its syncers and share

        struct TRepairSyncer {
            ui32 Generation;
            TActorId ActorId;
            TActorId Requester;
            ui64 Cookie;
        };
        THashMap<ui32, TRepairSyncer> RepairSyncers;
        THashMap<TActorId, ui32> RepairSyncerGroups;

        void Handle(NGroupSyncer::TEvRunMirror3dcRepair::TPtr& ev);
        void Handle(NGroupSyncer::TEvMirror3dcRepairScanResult::TPtr& ev);

        void UpdateSyncRateQuoter();
        void UpdateSyncerCounters();
        void ApplyWorkingSyncers(const NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate& update);
        bool StartSyncerIfNeeded(TWorkingSyncer& syncer);
        void Handle(TAutoPtr<TEventHandle<TEvNodeWardenNotifySyncerFinished>> ev);
        void Handle(TAutoPtr<TEventHandle<TEvNodeWardenStandbyDirty>> ev);
        void Handle(TAutoPtr<TEventHandle<TEvNodeWardenRegisterBridgeProxy>> ev);
        void Handle(TAutoPtr<TEventHandle<TEvNodeWardenStandbySealed>> ev);
        void ApplyStandbySeals(const NKikimrBlobStorage::TEvControllerNodeServiceSetUpdate& update);
        void SendStandbySeal(ui64 cookie, TStandbySealInProgress& seal, TActorId proxyId);
        void OnStandbySealResolved(ui64 cookie, TActorId proxyId);
        void CheckStandbySeals();
        bool FillInStandbyReports(NKikimrBlobStorage::TEvControllerUpdateSyncerState *update);
        void SendStandbyReports();
        bool FillInWorkingSyncer(NKikimrBlobStorage::TEvControllerUpdateSyncerState *update, TWorkingSyncer& syncer,
            bool forceProgress);
        void NotifySyncersProgress();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        TActorId DistributedConfigKeeperId;
        bool StateStorageProxyConfigured = false;
        TIntrusivePtr<TStateStorageInfo> StateStorageInfo;
        TIntrusivePtr<TStateStorageInfo> BoardInfo;
        TIntrusivePtr<TStateStorageInfo> SchemeBoardInfo;

        void StartDistributedConfigKeeper();
        void ForwardToDistributedConfigKeeper(STATEFN_SIG);

        std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> StorageConfig;
        std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> CommittedStorageConfig;
        bool SelfManagementEnabled = false;
        TBridgeInfo::TPtr BridgeInfo;
        THashSet<TActorId> StorageConfigSubscribers;
        std::deque<TEvNodeWardenQueryStorageConfig::TPtr> PendingQueryStorageConfigQ;

        void Handle(TEvNodeWardenQueryStorageConfig::TPtr ev);
        void Handle(TEvNodeWardenStorageConfig::TPtr ev);
        void HandleUnsubscribe(STATEFN_SIG);
        void ApplyStorageConfig(const NKikimrBlobStorage::TNodeWardenServiceSet& current);
        void ApplyStateStorageConfig();
        void ApplyStaticServiceSet(const NKikimrBlobStorage::TNodeWardenServiceSet& ss);

        void Handle(TEventHandle<TEvNodeWardenQueryBaseConfig>::TPtr ev);

        void Handle(TEventHandle<TEvNodeWardenNotifyConfigMismatch>::TPtr ev);

        void Handle(TEventHandle<TEvNodeWardenReadMetadata>::TPtr ev);
        void Handle(TEventHandle<TEvNodeWardenWriteMetadata>::TPtr ev);
        std::optional<TPDiskKey> GetPDiskForMetadata(const TString& path);
        void Handle(TEvPrivate::TEvDereferencePDisk::TPtr ev);
        void Handle(TEvPrivate::TEvCleanupTemporaryPDisk::TPtr ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        ui64 NextInvokeCookie = 1;
        std::unordered_map<ui64, std::function<void(TEvNodeConfigInvokeOnRootResult&)>> InvokeCallbacks;

        void Handle(TEventHandle<TEvNodeConfigInvokeOnRootResult>::TPtr ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        struct TGroupResolverContext : TThrRefBase {
            struct TImpl;
            std::unique_ptr<TImpl> Impl;
            TGroupResolverContext();
            ~TGroupResolverContext();
        };
        TIntrusivePtr<TGroupResolverContext> GroupResolverContext = MakeIntrusive<TGroupResolverContext>();

        class TGroupResolverActor;

        IActor *CreateGroupResolverActor(ui32 groupId);
        void Handle(TEvNodeWardenQueryGroupInfo::TPtr ev);

        bool VDiskStatusChanged = false;
        ui64 MetricsSequence = 0; // sequence number of the last TEvControllerUpdateDiskStatus sent to BS_CONTROLLER

        STATEFN(StateOnline);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Inter-pile communication

        struct TInterpileRequest {
            struct TCommonPart {
               TActorId Sender;
                ui64 Cookie;
                TActorId InterconnectSessionId;
                ui32 RepliesRemaining = 0;
                NKikimrBlobStorage::TEvInterpilePutResult Result;

                TCommonPart(TEventHandle<TEvInterpilePut>& ev)
                    : Sender(ev.Sender)
                    , Cookie(ev.Cookie)
                    , InterconnectSessionId(ev.InterconnectSession)
                {
                    auto& msg = *ev.Get();
                    for (size_t i = 0; i < msg.Record.ItemsSize(); ++i) {
                        Result.AddItems();
                    }
                }
            };
            std::shared_ptr<TCommonPart> CommonPart;
            size_t Index;

            TInterpileRequest(std::shared_ptr<TCommonPart> commonPart, size_t index)
                : CommonPart(std::move(commonPart))
                , Index(index)
            {}
        };

        ui64 NextInterpileRequestCookie = 1;
        THashMap<ui64, TInterpileRequest> InterpileRequests;

        void Handle(TEvInterpilePut::TPtr ev);
        void Handle(TEvBlobStorage::TEvPutResult::TPtr ev);

        void Handle(TEvNodeWardenListLocalDDisks::TPtr ev);

    };

    bool DeriveStorageConfig(const NKikimrConfig::TAppConfig& appConfig, NKikimrBlobStorage::TStorageConfig *config,
        TString *errorReason, const NKikimrConfig::TDomainsConfig *previousDomains = nullptr);

    void EscapeHtmlString(IOutputStream& out, const TString& s);
    void OutputPrettyMessage(IOutputStream& out, const NProtoBuf::Message& message);

}

template<>
inline void Out<NKikimr::NStorage::TNodeWarden::TVSlotId>(IOutputStream& o, const NKikimr::NStorage::TNodeWarden::TVSlotId& x) {
    o << x.NodeId << ":" << x.PDiskId << ":" << x.VDiskSlotId;
}

template<>
struct THash<NKikimr::NStorage::TPDiskKey> {
    size_t operator ()(const NKikimr::NStorage::TPDiskKey& x) const { return x.Hash(); }
};
