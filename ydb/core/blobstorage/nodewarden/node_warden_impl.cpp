#include "node_warden.h"
#include "node_warden_events.h"
#include "node_warden_impl.h"
#include "distconf.h"

#include <ydb/core/blob_depot/s3_router_events.h>

#include <google/protobuf/util/message_differencer.h>
#include <ydb/core/config/validation/validators.h>
#include <ydb/core/blobstorage/common/immediate_control_defaults.h>
#include <ydb/core/blobstorage/crypto/secured_block.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_request_reporting.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_nodemonactor.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_data.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_util_space_color.h>
#include <ydb/core/blobstorage/pdisk/drivedata_serializer.h>
#include <ydb/core/blobstorage/syncer/group_state_barrier.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactbroker.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_operation_broker.h>
#include <ydb/core/blobstorage/vdisk/repl/blobstorage_replbroker.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_broker.h>
#include <ydb/library/pdisk_io/file_params.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/mind/bscontroller/yaml_config_helpers.h>
#include <ydb/core/base/nameservice.h>
#include <ydb/core/protos/cms.pb.h>
#include <ydb/core/protos/key.pb.h>
#include <util/folder/dirut.h>

#include <library/cpp/lwtrace/mon/mon_lwtrace.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

using namespace NKikimr;
using namespace NStorage;

namespace {

    constexpr ui64 DefaultReplTotalRequestBytesPerSecond = 500'000'000;
    constexpr ui64 DefaultReplTotalResponseBytesPerSecond = 500'000'000;
    constexpr ui64 DefaultReplPDiskBytesPerSecondHDD = 100'000'000;
    constexpr ui64 DefaultReplPDiskBytesPerSecondSSD = 200'000'000;
    constexpr ui64 DefaultReplPDiskBytesPerSecondNVME = 300'000'000;

} // anonymous namespace

TNodeWardenConfig::TNodeWardenConfig()
    : BlobStorageConfig(std::make_unique<NKikimrConfig::TBlobStorageConfig>())
    , NameserviceConfig(std::make_unique<NKikimrConfig::TStaticNameserviceConfig>())
    , AllVDiskKinds(new TAllVDiskKinds)
    , AllDriveModels(new NPDisk::TDriveModelDb)
    , FeatureFlags(std::make_unique<NKikimrConfig::TFeatureFlags>())
    , SelfHealStateRequestTimeout(TDuration::MicroSeconds(NKikimrCms::TCmsConfig::TSentinelConfig::
        TStateStorageSelfHealConfig::default_instance().GetSelfHealStateRequestTimeout()))
{}

TNodeWardenConfig::~TNodeWardenConfig()
{}

TNodeWarden::TNodeWarden(const TIntrusivePtr<TNodeWardenConfig> &cfg)
    : Cfg(cfg)
    , EnablePutBatching(Cfg->FeatureFlags->GetEnablePutBatchingForBlobStorage(), false, true)
    , EnableVPatch(Cfg->FeatureFlags->GetEnableVPatch(), false, true)
    , EnableLocalSyncLogDataCutting(1, 0, 1)
    , EnableSyncLogChunkCompressionHDD(1, 0, 1)
    , EnableSyncLogChunkCompressionSSD(0, 0, 1)
    , MaxSyncLogChunksInFlightHDD(10, 1, 1024)
    , MaxSyncLogChunksInFlightSSD(10, 1, 1024)
    , SyncLogMaxDiskAmount(0, 0, 1ull << 40)
    , SyncLogMaxMemAmount(64ull << 20, 0, 1ull << 30)
    , DefaultHugeGarbagePerMille(300, 1, 1000)
    , HugeDefragFreeSpaceBorderPerMille(260, 1, 1000)
    , MaxChunksToDefragInflight(10, 1, 1000)
    , FreshCompMaxInFlightWrites(10, 1, 1000)
    , FreshCompMaxInFlightReads(10, 1, 1000)
    , HullCompFreeSpaceThresholdPerMille(2000, 0, 100'000)
    , HullCompEmergencyMaxSsts(8, 0, 64)
    , HullCompEmergencyChunkReserve(1, 0, 64)
    , HullCompEmergencyEnableAtColor(15, 0, 60)
    , HullCompMaxInFlightWrites(10, 1, 1000)
    , HullCompMaxInFlightReads(20, 1, 1000)
    , HullCompFullCompPeriodSec(0, 0, 7 * 24 * 60 * 60)
    , HullCompThrottlerBytesRate(0, 0, 10'000'000'000) // 10 GB/s
    , GarbageThresholdToRunFullCompactionPerMille(0, 0, 300)
    , DefragThrottlerBytesRate(0, 0, 10'000'000'000) // 10 GB/s
    , ThrottlingDryRun(1, 0, 1)
    , ThrottlingMinLevel0SstCount(100, 1, 100000)
    , ThrottlingMaxLevel0SstCount(250, 1, 100000)
    , ThrottlingMinInplacedSizeHDD(20ull << 30, 1 << 20, 500ull << 40)
    , ThrottlingMaxInplacedSizeHDD(60ull << 30, 1 << 20, 500ull << 40)
    , ThrottlingMinInplacedSizeSSD(20ull << 30, 1 << 20, 500ull << 40)
    , ThrottlingMaxInplacedSizeSSD(60ull << 30, 1 << 20, 500ull << 40)
    , ThrottlingMinOccupancyPerMille(900, 1, 1000)
    , ThrottlingMaxOccupancyPerMille(950, 1, 1000)
    , ThrottlingMinLogChunkCount(100, 1, 100000)
    , ThrottlingMaxLogChunkCount(130, 1, 100000)
    , MaxInProgressStartupDataSyncCount(0, 0, 10000)
    , MaxInProgressStartupDataSyncPerPDiskCount(0, 0, 10000)
    , MaxInProgressLocalRecoveryCount(0, 0, 10000)
    , MaxInProgressLocalRecoveryPerPDiskCount(0, 0, 10000)
    , MaxInProgressSyncCount(0, 0, 1000)
    , EnablePhantomFlagStorage(1, 0, 1)
    , EnablePersistentPhantomFlagStorage(0, 0, 1)
    , PhantomFlagStorageLimitPerVDiskBytes(10'000'000, 0, 100'000'000'000)
    , VolatilePhantomFlagStorageBlobSizeLimitBytes(1'000'000, 1, 10'000'000)
    , EnableChecksumReadValidationOnVDisk(0, 0, 1)
    , EnableChecksumWriteValidationOnVDisk(0, 0, 1)
    , EnableVDiskSectorPreparation(0, 0, 1)
    , EnableChunkKeeper(0, 0, 1)
    , SpaceReportPeriodSeconds(0, 0, 86400)
    , MaxCommonLogChunksHDD(NPDisk::MaxCommonLogChunks, 1, 1'000'000)
    , MaxCommonLogChunksSSD(NPDisk::MaxCommonLogChunks, 1, 1'000'000)
    , CommonStaticLogChunks(NPDisk::CommonStaticLogChunks, 1, 1'000'000)
    , MaxActiveCompactionsPerPDisk(0, 0, 1'000'000)
    , CostMetricsParametersByMedia({
        TCostMetricsParameters{200},
        TCostMetricsParameters{50},
        TCostMetricsParameters{32},
    })
    , SlowDiskThreshold(std::round(DefaultSlowDiskThreshold * 1000), 1, 1'000'000)
    , SlowDiskThresholdHDD(std::round(DefaultSlowDiskThreshold * 1000), 1, 1'000'000)
    , SlowDiskThresholdSSD(std::round(DefaultSlowDiskThreshold * 1000), 1, 1'000'000)
    , PredictedDelayMultiplier(std::round(DefaultPredictedDelayMultiplier * 1000), 0, 1'000'000)
    , PredictedDelayMultiplierHDD(std::round(DefaultPredictedDelayMultiplier * 1000), 0, 1'000'000)
    , PredictedDelayMultiplierSSD(std::round(DefaultPredictedDelayMultiplier * 1000), 0, 1'000'000)
    , MaxNumOfSlowDisks(DefaultMaxNumOfSlowDisks, 1, 2)
    , MaxNumOfSlowDisksHDD(DefaultMaxNumOfSlowDisks, 1, 2)
    , MaxNumOfSlowDisksSSD(DefaultMaxNumOfSlowDisks, 1, 2)
    , LongRequestThresholdMs(50'000, 1, 1'000'000)
    , ReportingControllerBucketSize(1, 1, 100'000)
    , ReportingControllerLeakDurationMs(60'000, 1, 3'600'000)
    , ReportingControllerLeakRate(1, 1, 100'000)
    , MaxPutTimeoutSeconds(DefaultMaxPutTimeout.Seconds(), 1, 1'000'000)
    , DormantTimeoutMinutes(DefaultDormantTimeout.Minutes(), 0, 1'000'000)
    , EnableChecksumCalcAndValidationOnDsProxy(0, 0, 1)
    , EnableDeepScrubbing(false, false, true)
    , EnableFreshSyncDataThrottling(0, 0, 1)
    , EnableStorageRetroTraceGeneration(DefaultEnableStorageRetroTraceGeneration, false, true)
    , EnableStorageRetroTraceCollectionSlowRequests(DefaultEnableStorageRetroTraceCollectionSlowRequests, false, true)
{
    Y_ABORT_UNLESS(Cfg->BlobStorageConfig->GetServiceSet().AvailabilityDomainsSize() <= 1);
    AvailDomainId = 1;
    for (const auto& domain : Cfg->BlobStorageConfig->GetServiceSet().GetAvailabilityDomains()) {
        AvailDomainId = domain;
    }
    if (Cfg->DomainsConfig) {
        for (const auto& ssconf : Cfg->DomainsConfig->GetStateStorage()) {
            BuildStateStorageInfos(ssconf, StateStorageInfo, BoardInfo, SchemeBoardInfo);
            StateStorageProxyConfigured = true;
        }
    }
}

STATEFN(TNodeWarden::StateOnline) {
    switch (ev->GetTypeRewrite()) {
        fFunc(TEvBlobStorage::TEvPut::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvGet::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvGetBlock::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvBlock::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvPatch::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvDiscover::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvRange::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvCollectGarbage::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvStatus::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvAssimilate::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvBunchOfEvents::EventType, HandleForwarded);
        fFunc(TEvBlobStorage::TEvCheckIntegrity::EventType, HandleForwarded);
        fFunc(TEvRequestProxySessionsState::EventType, HandleForwarded);

        cFunc(TEvPrivate::EvGroupPendingQueueTick, HandleGroupPendingQueueTick);

        hFunc(NIncrHuge::TEvIncrHugeInit, HandleIncrHugeInit);

        hFunc(TEvInterconnect::TEvNodeInfo, Handle);
        hFunc(TEvInterconnect::TEvNodesInfo, Handle);

        hFunc(TEvTabletPipe::TEvClientConnected, Handle);
        hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);

        hFunc(NPDisk::TEvSlayResult, Handle);
        hFunc(NPDisk::TEvShredPDiskResult, Handle);
        hFunc(NPDisk::TEvShredPDisk, Handle);
        hFunc(NPDisk::TEvChangeExpectedSlotCountResult, Handle);

        hFunc(TEvRegisterPDiskLoadActor, Handle);

        hFunc(TEvStatusUpdate, Handle);
        hFunc(TEvBlobStorage::TEvDropDonor, Handle);
        hFunc(TEvBlobStorage::TEvAskRestartVDisk, Handle);
        hFunc(TEvBlobStorage::TEvAskWardenRestartPDisk, Handle);
        hFunc(TEvBlobStorage::TEvNotifyWardenPDiskRestarted, Handle);

        hFunc(TEvGroupStatReport, Handle);

        hFunc(TEvBlobStorage::TEvControllerNodeServiceSetUpdate, Handle);
        hFunc(TEvBlobStorage::TEvUpdateGroupInfo, Handle);
        hFunc(TEvBlobStorage::TEvControllerUpdateDiskStatus, Handle);
        hFunc(TEvBlobStorage::TEvControllerGroupMetricsExchange, Handle);
        hFunc(TEvBlobStorage::TEvControllerSubscribeDatabaseSpace, Handle);
        hFunc(TEvBlobStorage::TEvControllerDatabaseSpaceState, Handle);
        hFunc(TEvents::TEvUndelivered, Handle);
        hFunc(TEvPrivate::TEvSendDiskMetrics, Handle);
        hFunc(TEvPrivate::TEvUpdateStats, Handle);
        hFunc(TEvPrivate::TEvUpdateNodeDrives, Handle);
        hFunc(TEvPrivate::TEvRetrySaveConfig, Handle);
        hFunc(TEvPrivate::TEvRetrySlay, Handle);
        hFunc(TEvPrivate::TEvRestartDrainReminder, Handle);

        hFunc(NMon::TEvHttpInfo, Handle);
        cFunc(NActors::TEvents::TSystem::Poison, PassAway);

        hFunc(TEvBlobStorage::TEvControllerScrubQueryStartQuantum, Handle);
        hFunc(TEvBlobStorage::TEvControllerScrubStartQuantum, Handle);
        hFunc(TEvBlobStorage::TEvControllerScrubQuantumFinished, Handle);

        hFunc(TEvents::TEvInvokeResult, Handle);

        hFunc(TEvNodeWardenQueryGroupInfo, Handle);
        hFunc(TEvNodeWardenQueryStorageConfig, Handle);
        hFunc(TEvNodeWardenStorageConfig, Handle);
        fFunc(TEvents::TSystem::Unsubscribe, HandleUnsubscribe);

        // proxy requests for the NodeWhiteboard to prevent races
        hFunc(NNodeWhiteboard::TEvWhiteboard::TEvBSGroupStateUpdate, Handle);

        hFunc(TEvBlobStorage::TEvControllerConfigRequest, Handle);
        hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle);

        cFunc(TEvPrivate::EvReadCache, HandleReadCache);
        fFunc(TEvPrivate::EvGetGroup, HandleGetGroup);

        fFunc(TEvBlobStorage::EvNodeConfigPush, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeConfigReversePush, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeConfigUnbind, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeConfigScatter, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeConfigGather, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeConfigInvokeOnRoot, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeConfigBeat, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeConfigBeatAck, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeWardenDynamicConfigSubscribe, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeWardenDynamicConfigPush, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeWardenUpdateCache, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeWardenQueryCache, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeWardenUnsubscribeFromCache, ForwardToDistributedConfigKeeper);
        fFunc(TEvBlobStorage::EvNodeWardenUpdateConfigFromPeer, ForwardToDistributedConfigKeeper);

        hFunc(TEvNodeWardenQueryBaseConfig, Handle);
        hFunc(TEvNodeConfigInvokeOnRootResult, Handle);
        hFunc(TEvNodeWardenNotifyConfigMismatch, Handle);

        fFunc(TEvents::TSystem::Gone, HandleGone);

        hFunc(TEvNodeWardenReadMetadata, Handle);
        hFunc(TEvNodeWardenWriteMetadata, Handle);
        hFunc(TEvPrivate::TEvDereferencePDisk, Handle);
        hFunc(TEvPrivate::TEvCleanupTemporaryPDisk, Handle);
        hFunc(TEvents::TEvPoisonTaken, Handle);

        hFunc(TEvNodeWardenQueryCacheResult, Handle);

        hFunc(TEvNodeWardenNotifySyncerFinished, Handle);
        hFunc(NGroupSyncer::TEvRunMirror3dcRepair, Handle);
        hFunc(NGroupSyncer::TEvMirror3dcRepairScanResult, Handle);
        hFunc(TEvNodeWardenStandbyDirty, Handle);
        hFunc(TEvNodeWardenRegisterBridgeProxy, Handle);
        hFunc(TEvNodeWardenStandbySealed, Handle);

        hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
        hFunc(NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionResponse, Handle);
        hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);

        hFunc(TEvInterpilePut, Handle);
        hFunc(TEvBlobStorage::TEvPutResult, Handle);

        hFunc(TEvNodeWardenListLocalDDisks, Handle);

        hFunc(TEvNodeWardenAcquireBlobDepotS3Router, Handle);
        hFunc(TEvNodeWardenReleaseBlobDepotS3Router, Handle);

        default:
            EnqueuePendingMessage(ev);
            break;
    }

    if (VDiskStatusChanged) {
        SendDiskMetrics(false);
        VDiskStatusChanged = false;
    }
}

void TNodeWarden::RemoveDrivesWithBadSerialsAndReport(TVector<NPDisk::TDriveData>& drives, TStringStream& details) {
    // Serial number's size definitely won't exceed this number of bytes.
    size_t maxSerialSizeInBytes = 100;

    auto isValidSerial = [maxSerialSizeInBytes](TString& serial) {
        if (serial.size() > maxSerialSizeInBytes) {
            // Not sensible size.
            return false;
        }

        // Check if serial number contains only ASCII characters.
        for (size_t i = 0; i < serial.size(); ++i) {
            i8 c = serial[i];

            if (c <= 0) {
                // Encountered null terminator earlier than expected or non-ASCII character.
                return false;
            }

            if (!isprint(c)) {
                // Encountered non-printable character.
                return false;
            }
        }

        return true;
    };

    std::unordered_set<TString> drivePaths;

    for (const auto& drive : drives) {
        drivePaths.insert(drive.Path);
    }

    // Remove counters for drives that are no longer present.
    for (auto countersIt = ByPathDriveCounters.begin(); countersIt != ByPathDriveCounters.end();) {
        if (drivePaths.find(countersIt->first) == drivePaths.end()) {
            countersIt = ByPathDriveCounters.erase(countersIt);
        } else {
            countersIt++;
        }
    }

    // Prepare removal of drives with invalid serials.
    auto toRemove = std::remove_if(drives.begin(), drives.end(), [&isValidSerial](auto& driveData) {
        TString& serial = driveData.SerialNumber;

        return !isValidSerial(serial);
    });

    // Add counters for every drive path.
    for (auto it = drives.begin(); it != toRemove; ++it) {
        TString& path = it->Path;
        ByPathDriveCounters.try_emplace(path, AppData()->Counters, path);
    }

    // And for drives with invalid serials log serial and report to the monitoring.
    for (auto it = toRemove; it != drives.end(); ++it) {
        TString& serial = it->SerialNumber;
        TString& path = it->Path;

        auto [mapIt, _] = ByPathDriveCounters.try_emplace(path, AppData()->Counters, path);

        // Cut string in case it exceeds max size.
        size_t size = std::min(serial.size(), maxSerialSizeInBytes);

        // Encode in case it contains weird symbols.
        TString encoded = Base64Encode(serial.substr(0, size));

        // Output bad serial number in base64 encoding.
        YDB_LOG_WARN_COMP(BS_NODE, "Bad serial number",
            {"marker", "NW03"},
            {"path", path},
            {"serialBase64", encoded},
            {"details", details.Str()});

        mapIt->second.BadSerialsRead->Inc();
    }

    // Remove drives with invalid serials.
    drives.erase(toRemove, drives.end());
}

TVector<NPDisk::TDriveData> TNodeWarden::ListLocalDrives() {
    if (!AppData()->FeatureFlags.GetEnableDriveSerialsDiscovery()) {
        return {};
    }

    TStringStream details;
    TVector<NPDisk::TDriveData> drives = ListDevicesWithPartlabel(details);

    try {
        TString raw = TFileInput(MockDevicesPath).ReadAll();
        if (google::protobuf::TextFormat::ParseFromString(raw, &MockDevicesConfig)) {
            for (const auto& device : MockDevicesConfig.GetDevices()) {
                NPDisk::TDriveData data;
                DriveDataToDriveData(device, data);
                drives.push_back(data);
            }
        } else {
            YDB_LOG_WARN_COMP(BS_NODE, "Error parsing mock devices protobuf from file",
                {"marker", "NW01"},
                {"path", MockDevicesPath});
        }
    } catch (...) {
        YDB_LOG_INFO_COMP(BS_NODE, "Unable to find mock devices file",
            {"marker", "NW90"},
            {"path", MockDevicesPath});
    }

    std::sort(drives.begin(), drives.end(), [] (const auto& lhs, const auto& rhs) {
        return lhs.Path < rhs.Path;
    });

    RemoveDrivesWithBadSerialsAndReport(drives, details);

    return drives;
}

void TNodeWarden::StartInvalidGroupProxy() {
    const ui32 groupId = Max<ui32>();
    YDB_LOG_DEBUG_COMP(BS_NODE, "StartInvalidGroupProxy",
        {"marker", "NW11"},
        {"groupId", groupId});
    TActivationContext::ActorSystem()->RegisterLocalService(MakeBlobStorageProxyID(groupId), Register(
        CreateBlobStorageGroupEjectedProxy(groupId, DsProxyNodeMon, DormantTimeoutMinutes),
        TMailboxType::ReadAsFilled, AppData()->SystemPoolId));
}

void TNodeWarden::StopInvalidGroupProxy() {
    ui32 groupId = Max<ui32>();
    YDB_LOG_DEBUG_COMP(BS_NODE, "StopInvalidGroupProxy",
        {"marker", "NW15"},
        {"groupId", groupId});
    TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, MakeBlobStorageProxyID(groupId), {}, nullptr, 0));
}

void TNodeWarden::StartRequestReportingThrottler() {
    YDB_LOG_DEBUG_COMP(BS_NODE, "StartRequestReportingThrottler",
        {"marker", "NW62"});
    Register(CreateRequestReportingThrottler(ReportingControllerBucketSize, ReportingControllerLeakDurationMs, ReportingControllerLeakRate));
}

void TNodeWarden::PassAway() {
    YDB_LOG_DEBUG_COMP(BS_NODE, "PassAway",
        {"marker", "NW25"});

    Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
        new NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest(SelfId()));

    NTabletPipe::CloseClient(SelfId(), PipeClientId);
    WorkingSyncers.clear();
    UpdateSyncerCounters();
    if (BridgeSyncNodeCounters) {
        BridgeSyncNodeCounters->RateLimit->Set(0);
    }
    StopInvalidGroupProxy();
    TerminateBlobDepotS3Routers();
    TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, DsProxyNodeMonActor, {}, nullptr, 0));
    return TActorBootstrapped::PassAway();
}

void TNodeWarden::ApplyReplBrokerConfig(
        const NKikimrBlobStorage::TNodeWardenServiceSet::TReplBrokerConfig& config) {
    ReplTotalRequestBytesPerSecond = DefaultReplTotalRequestBytesPerSecond;
    if (config.HasTotalRequestBytesPerSecond()) {
        ReplTotalRequestBytesPerSecond = config.GetTotalRequestBytesPerSecond();
    } else if (config.HasRateBytesPerSecond()) {
        ReplTotalRequestBytesPerSecond = config.GetRateBytesPerSecond();
    }

    ReplTotalResponseBytesPerSecond = config.HasTotalResponseBytesPerSecond()
        ? config.GetTotalResponseBytesPerSecond()
        : DefaultReplTotalResponseBytesPerSecond;

    ReplPDiskRates.clear();
    ReplPDiskRates.emplace(NPDisk::DEVICE_TYPE_ROT,
        TReplPDiskRate{DefaultReplPDiskBytesPerSecondHDD, DefaultReplPDiskBytesPerSecondHDD});
    ReplPDiskRates.emplace(NPDisk::DEVICE_TYPE_SSD,
        TReplPDiskRate{DefaultReplPDiskBytesPerSecondSSD, DefaultReplPDiskBytesPerSecondSSD});
    ReplPDiskRates.emplace(NPDisk::DEVICE_TYPE_NVME,
        TReplPDiskRate{DefaultReplPDiskBytesPerSecondNVME, DefaultReplPDiskBytesPerSecondNVME});

    for (const auto& item : config.GetMediaTypeQuota()) {
        const auto it = ReplPDiskRates.find(PDiskTypeToPDiskType(item.GetType()));
        if (it == ReplPDiskRates.end()) {
            continue;
        }
        if (item.HasReadBytesPerSecond()) {
            it->second.ReadBytesPerSecond = item.GetReadBytesPerSecond();
        }
        if (item.HasWriteBytesPerSecond()) {
            it->second.WriteBytesPerSecond = item.GetWriteBytesPerSecond();
        }
    }

    if (ReplNodeRequestQuoter) {
        ReplNodeRequestQuoter->UpdateBytesPerSecond(ReplTotalRequestBytesPerSecond);
    }
    if (ReplNodeResponseQuoter) {
        ReplNodeResponseQuoter->UpdateBytesPerSecond(ReplTotalResponseBytesPerSecond);
    }

    for (auto& [_, pdisk] : LocalPDisks) {
        const TPDiskCategory category(pdisk.Record.GetPDiskCategory());
        const auto it = ReplPDiskRates.find(category.Type());
        if (it == ReplPDiskRates.end()) {
            continue;
        }
        if (pdisk.ReplPDiskReadQuoter) {
            pdisk.ReplPDiskReadQuoter->UpdateBytesPerSecond(it->second.ReadBytesPerSecond);
        }
        if (pdisk.ReplPDiskWriteQuoter) {
            pdisk.ReplPDiskWriteQuoter->UpdateBytesPerSecond(it->second.WriteBytesPerSecond);
        }
    }
}

void TNodeWarden::Bootstrap() {
    YDB_LOG_DEBUG_COMP(BS_NODE, "Bootstrap",
        {"marker", "NW26"});

    NGroupSyncer::RegisterGroupStateBarrierControls();
    LocalNodeId = SelfId().NodeId();
    WhiteboardId = NNodeWhiteboard::MakeNodeWhiteboardServiceId(LocalNodeId);

    Become(&TThis::StateOnline, TDuration::Seconds(10), new TEvPrivate::TEvSendDiskMetrics());

    const auto& dyn = AppData()->DynamicNameserviceConfig;
    ui32 maxStaticNodeId = dyn ? dyn->MaxStaticNodeId : Max<ui32>();
    bool checkNodeDrives = (LocalNodeId <= maxStaticNodeId);
    if (checkNodeDrives) {
        Schedule(TDuration::Seconds(10), new TEvPrivate::TEvUpdateNodeDrives());
    }

    NLwTraceMonPage::ProbeRegistry().AddProbesList(LWTRACE_GET_PROBES(BLOBSTORAGE_PROVIDER));

    TActorSystem *actorSystem = TActivationContext::ActorSystem();
    if (auto mon = AppData()->Mon) {

        TString name = "NodeWarden";
        TString path = ::to_lower(name);
        NMonitoring::TIndexMonPage *actorsMonPage = mon->RegisterIndexPage("actors", "Actors");

        mon->RegisterActorPage(actorsMonPage, path, name, false, actorSystem, SelfId());
    }

    DsProxyNodeMon = new TDsProxyNodeMon(AppData()->Counters, true);
    DsProxyNodeMonActor = Register(CreateDsProxyNodeMon(DsProxyNodeMon));
    DsProxyPerPoolCounters = new TDsProxyPerPoolCounters(AppData()->Counters);

    CacheFileWriteError = GetServiceCounters(AppData()->Counters, "config")->GetCounter("CacheFileWriteError");
    CacheFileWriteError->Set(0);

    Schedule(TDuration::Seconds(1), new TEvPrivate::TEvUpdateStats);

    const auto& replBrokerConfig = Cfg->BlobStorageConfig->GetServiceSet().GetReplBrokerConfig();
    ApplyReplBrokerConfig(replBrokerConfig);

    if (actorSystem && actorSystem->AppData<TAppData>() && actorSystem->AppData<TAppData>()->Icb) {
        const TIntrusivePtr<NKikimr::TControlBoard>& icb = actorSystem->AppData<TAppData>()->Icb;

        TControlBoard::RegisterLocalControl(EnablePutBatching, icb->BlobStorage.EnablePutBatching);
        TControlBoard::RegisterLocalControl(EnableVPatch, icb->BlobStorage.EnableVPatch);
        TControlBoard::RegisterSharedControl(EnableLocalSyncLogDataCutting, icb->VDiskControls.EnableLocalSyncLogDataCutting);
        TControlBoard::RegisterSharedControl(EnableSyncLogChunkCompressionHDD, icb->VDiskControls.EnableSyncLogChunkCompressionHDD);
        TControlBoard::RegisterSharedControl(EnableSyncLogChunkCompressionSSD, icb->VDiskControls.EnableSyncLogChunkCompressionSSD);
        TControlBoard::RegisterSharedControl(MaxSyncLogChunksInFlightHDD, icb->VDiskControls.MaxSyncLogChunksInFlightHDD);
        TControlBoard::RegisterSharedControl(MaxSyncLogChunksInFlightSSD, icb->VDiskControls.MaxSyncLogChunksInFlightSSD);
        TControlBoard::RegisterSharedControl(SyncLogMaxDiskAmount, icb->VDiskControls.SyncLogMaxDiskAmount);
        TControlBoard::RegisterSharedControl(SyncLogMaxMemAmount, icb->VDiskControls.SyncLogMaxMemAmount);
        TControlBoard::RegisterSharedControl(DefaultHugeGarbagePerMille, icb->VDiskControls.DefaultHugeGarbagePerMille);
        TControlBoard::RegisterSharedControl(HugeDefragFreeSpaceBorderPerMille, icb->VDiskControls.HugeDefragFreeSpaceBorderPerMille);
        TControlBoard::RegisterSharedControl(MaxChunksToDefragInflight, icb->VDiskControls.MaxChunksToDefragInflight);
        TControlBoard::RegisterSharedControl(FreshCompMaxInFlightWrites, icb->VDiskControls.FreshCompMaxInFlightWrites);
        TControlBoard::RegisterSharedControl(FreshCompMaxInFlightReads, icb->VDiskControls.FreshCompMaxInFlightReads);
        TControlBoard::RegisterSharedControl(HullCompMaxInFlightWrites, icb->VDiskControls.HullCompMaxInFlightWrites);
        TControlBoard::RegisterSharedControl(HullCompMaxInFlightReads, icb->VDiskControls.HullCompMaxInFlightReads);
        TControlBoard::RegisterSharedControl(HullCompFullCompPeriodSec, icb->VDiskControls.HullCompFullCompPeriodSec);
        TControlBoard::RegisterSharedControl(HullCompThrottlerBytesRate, icb->VDiskControls.HullCompThrottlerBytesRate);
        TControlBoard::RegisterSharedControl(GarbageThresholdToRunFullCompactionPerMille, icb->VDiskControls.GarbageThresholdToRunFullCompactionPerMille);
        TControlBoard::RegisterSharedControl(HullCompFreeSpaceThresholdPerMille, icb->VDiskControls.HullCompFreeSpaceThresholdPerMille);
        TControlBoard::RegisterSharedControl(HullCompEmergencyMaxSsts, icb->VDiskControls.HullCompEmergencyMaxSsts);
        TControlBoard::RegisterSharedControl(HullCompEmergencyChunkReserve, icb->VDiskControls.HullCompEmergencyChunkReserve);
        TControlBoard::RegisterSharedControl(HullCompEmergencyEnableAtColor, icb->VDiskControls.HullCompEmergencyEnableAtColor);
        TControlBoard::RegisterSharedControl(DefragThrottlerBytesRate, icb->VDiskControls.DefragThrottlerBytesRate);

        TControlBoard::RegisterSharedControl(ThrottlingDryRun, icb->VDiskControls.ThrottlingDryRun);
        TControlBoard::RegisterSharedControl(ThrottlingMinLevel0SstCount, icb->VDiskControls.ThrottlingMinLevel0SstCount);
        TControlBoard::RegisterSharedControl(ThrottlingMaxLevel0SstCount, icb->VDiskControls.ThrottlingMaxLevel0SstCount);
        TControlBoard::RegisterSharedControl(ThrottlingMinInplacedSizeHDD, icb->VDiskControls.ThrottlingMinInplacedSizeHDD);
        TControlBoard::RegisterSharedControl(ThrottlingMaxInplacedSizeHDD, icb->VDiskControls.ThrottlingMaxInplacedSizeHDD);
        TControlBoard::RegisterSharedControl(ThrottlingMinInplacedSizeSSD, icb->VDiskControls.ThrottlingMinInplacedSizeSSD);
        TControlBoard::RegisterSharedControl(ThrottlingMaxInplacedSizeSSD, icb->VDiskControls.ThrottlingMaxInplacedSizeSSD);
        TControlBoard::RegisterSharedControl(ThrottlingMinOccupancyPerMille, icb->VDiskControls.ThrottlingMinOccupancyPerMille);
        TControlBoard::RegisterSharedControl(ThrottlingMaxOccupancyPerMille, icb->VDiskControls.ThrottlingMaxOccupancyPerMille);
        TControlBoard::RegisterSharedControl(ThrottlingMinLogChunkCount, icb->VDiskControls.ThrottlingMinLogChunkCount);
        TControlBoard::RegisterSharedControl(ThrottlingMaxLogChunkCount, icb->VDiskControls.ThrottlingMaxLogChunkCount);

        TControlBoard::RegisterSharedControl(MaxInProgressSyncCount, icb->VDiskControls.MaxInProgressSyncCount);
        TControlBoard::RegisterSharedControl(EnablePhantomFlagStorage, icb->VDiskControls.EnablePhantomFlagStorage);
        TControlBoard::RegisterSharedControl(EnablePersistentPhantomFlagStorage, icb->VDiskControls.EnablePersistentPhantomFlagStorage);
        TControlBoard::RegisterSharedControl(PhantomFlagStorageLimitPerVDiskBytes, icb->VDiskControls.PhantomFlagStorageLimitPerVDiskBytes);
        TControlBoard::RegisterSharedControl(VolatilePhantomFlagStorageBlobSizeLimitBytes,
                icb->VDiskControls.VolatilePhantomFlagStorageBlobSizeLimitBytes);
        TControlBoard::RegisterSharedControl(EnableChecksumReadValidationOnVDisk, icb->VDiskControls.EnableChecksumReadValidationOnVDisk);
        TControlBoard::RegisterSharedControl(EnableChecksumWriteValidationOnVDisk, icb->VDiskControls.EnableChecksumWriteValidationOnVDisk);
        TControlBoard::RegisterSharedControl(EnableVDiskSectorPreparation, icb->VDiskControls.EnableVDiskSectorPreparation);
        TControlBoard::RegisterSharedControl(EnableChunkKeeper, icb->VDiskControls.EnableChunkKeeper);
        TControlBoard::RegisterSharedControl(SpaceReportPeriodSeconds, icb->VDiskControls.SpaceReportPeriodSeconds);

        TControlBoard::RegisterSharedControl(MaxInProgressStartupDataSyncCount, icb->VDiskControls.MaxInProgressStartupDataSyncCount);
        TControlBoard::RegisterSharedControl(MaxInProgressStartupDataSyncPerPDiskCount, icb->VDiskControls.MaxInProgressStartupDataSyncPerPDiskCount);
        TControlBoard::RegisterSharedControl(MaxInProgressLocalRecoveryCount, icb->VDiskControls.MaxInProgressLocalRecoveryCount);
        TControlBoard::RegisterSharedControl(MaxInProgressLocalRecoveryPerPDiskCount, icb->VDiskControls.MaxInProgressLocalRecoveryPerPDiskCount);

        TControlBoard::RegisterSharedControl(MaxCommonLogChunksHDD, icb->PDiskControls.MaxCommonLogChunksHDD);
        TControlBoard::RegisterSharedControl(MaxCommonLogChunksSSD, icb->PDiskControls.MaxCommonLogChunksSSD);
        TControlBoard::RegisterSharedControl(CommonStaticLogChunks, icb->PDiskControls.CommonStaticLogChunks);
        TControlBoard::RegisterSharedControl(MaxActiveCompactionsPerPDisk, icb->PDiskControls.MaxActiveCompactionsPerPDisk);

        TControlBoard::RegisterSharedControl(CostMetricsParametersByMedia[NPDisk::DEVICE_TYPE_ROT].BurstThresholdNs,
                icb->VDiskControls.BurstThresholdNsHDD);
        TControlBoard::RegisterSharedControl(CostMetricsParametersByMedia[NPDisk::DEVICE_TYPE_SSD].BurstThresholdNs,
                icb->VDiskControls.BurstThresholdNsSSD);
        TControlBoard::RegisterSharedControl(CostMetricsParametersByMedia[NPDisk::DEVICE_TYPE_NVME].BurstThresholdNs,
                icb->VDiskControls.BurstThresholdNsNVME);
        TControlBoard::RegisterSharedControl(CostMetricsParametersByMedia[NPDisk::DEVICE_TYPE_ROT].DiskTimeAvailableScale,
                icb->VDiskControls.DiskTimeAvailableScaleHDD);
        TControlBoard::RegisterSharedControl(CostMetricsParametersByMedia[NPDisk::DEVICE_TYPE_SSD].DiskTimeAvailableScale,
                icb->VDiskControls.DiskTimeAvailableScaleSSD);
        TControlBoard::RegisterSharedControl(CostMetricsParametersByMedia[NPDisk::DEVICE_TYPE_NVME].DiskTimeAvailableScale,
                icb->VDiskControls.DiskTimeAvailableScaleNVME);

        TControlBoard::RegisterSharedControl(SlowDiskThreshold, icb->DSProxyControls.SlowDiskThreshold);
        TControlBoard::RegisterSharedControl(SlowDiskThresholdHDD, icb->DSProxyControls.SlowDiskThresholdHDD);
        TControlBoard::RegisterSharedControl(SlowDiskThresholdSSD, icb->DSProxyControls.SlowDiskThresholdSSD);

        TControlBoard::RegisterSharedControl(PredictedDelayMultiplier, icb->DSProxyControls.PredictedDelayMultiplier);
        TControlBoard::RegisterSharedControl(PredictedDelayMultiplierHDD, icb->DSProxyControls.PredictedDelayMultiplierHDD);
        TControlBoard::RegisterSharedControl(PredictedDelayMultiplierSSD, icb->DSProxyControls.PredictedDelayMultiplierSSD);

        TControlBoard::RegisterSharedControl(MaxNumOfSlowDisks, icb->DSProxyControls.MaxNumOfSlowDisks);
        TControlBoard::RegisterSharedControl(MaxNumOfSlowDisksHDD, icb->DSProxyControls.MaxNumOfSlowDisksHDD);
        TControlBoard::RegisterSharedControl(MaxNumOfSlowDisksSSD, icb->DSProxyControls.MaxNumOfSlowDisksSSD);

        TControlBoard::RegisterSharedControl(EnableDeepScrubbing, icb->VDiskControls.EnableDeepScrubbing);

        TControlBoard::RegisterSharedControl(LongRequestThresholdMs, icb->DSProxyControls.LongRequestThresholdMs);
        TControlBoard::RegisterSharedControl(ReportingControllerBucketSize, icb->DSProxyControls.RequestReportingSettings.BucketSize);
        TControlBoard::RegisterSharedControl(ReportingControllerLeakDurationMs, icb->DSProxyControls.RequestReportingSettings.LeakDurationMs);
        TControlBoard::RegisterSharedControl(ReportingControllerLeakRate, icb->DSProxyControls.RequestReportingSettings.LeakRate);
        TControlBoard::RegisterSharedControl(MaxPutTimeoutSeconds, icb->DSProxyControls.MaxPutTimeoutSeconds);
        TControlBoard::RegisterSharedControl(DormantTimeoutMinutes, icb->DSProxyControls.DormantTimeoutMinutes);
        TControlBoard::RegisterSharedControl(EnableChecksumCalcAndValidationOnDsProxy, icb->DSProxyControls.EnableChecksumCalcAndValidationOnDsProxy);

        TControlBoard::RegisterSharedControl(EnableFreshSyncDataThrottling, icb->VDiskControls.EnableFreshSyncDataThrottling);
        TControlBoard::RegisterSharedControl(EnableStorageRetroTraceGeneration,
                icb->RetroTracingControls.EnableStorageGeneration);
        TControlBoard::RegisterSharedControl(EnableStorageRetroTraceCollectionSlowRequests,
                icb->RetroTracingControls.EnableStorageCollectionSlowRequests);

        TControlBoard::RegisterSharedControl(UseFixedVDiskSlotSize, icb->PDiskControls.UseFixedVDiskSlotSize);
        UseFixedVDiskSlotSizeCached = UseFixedVDiskSlotSize;
    }

    // start replication broker
    ReplNodeRequestQuoter = std::make_shared<TReplQuoter>(ReplTotalRequestBytesPerSecond);
    ReplNodeResponseQuoter = std::make_shared<TReplQuoter>(ReplTotalResponseBytesPerSecond);

    const ui64 maxBytes = replBrokerConfig.GetMaxInFlightReadBytes();
    actorSystem->RegisterLocalService(MakeBlobStorageReplBrokerID(), Register(CreateReplBrokerActor(maxBytes)));

    actorSystem->RegisterLocalService(MakeBlobStorageLocalRecoveryBrokerID(), Register(
        CreateVDiskOperationBrokerActor(MaxInProgressLocalRecoveryCount, MaxInProgressLocalRecoveryPerPDiskCount)));

    actorSystem->RegisterLocalService(MakeBlobStorageStartupDataSyncBrokerID(), Register(
        CreateVDiskOperationBrokerActor(MaxInProgressStartupDataSyncCount, MaxInProgressStartupDataSyncPerPDiskCount)));

    actorSystem->RegisterLocalService(MakeBlobStorageSyncBrokerID(), Register(
        CreateSyncBrokerActor(MaxInProgressSyncCount)));

    // create bridge syncer rate quoter
    SyncRateConfigLimit = Cfg->BlobStorageConfig->GetBridgeSyncRateBytesPerSecond();
    SyncRateQuoter = std::make_shared<TReplQuoter>(SyncRateConfigLimit);
    UpdateSyncerCounters();

    // start compaction broker
    actorSystem->RegisterLocalService(MakeBlobStorageCompBrokerID(), Register(
        CreateCompBrokerActor(MaxActiveCompactionsPerPDisk, AppData()->Counters)));

    // determine if we are running in 'mock' mode
    EnableProxyMock = Cfg->BlobStorageConfig->GetServiceSet().GetEnableProxyMock();

    // fill in a base storage config (from the file)
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableBlobStorageConfig()->CopyFrom(*Cfg->BlobStorageConfig);
    appConfig.MutableNameserviceConfig()->CopyFrom(*Cfg->NameserviceConfig);
    if (Cfg->DomainsConfig) {
        appConfig.MutableDomainsConfig()->CopyFrom(*Cfg->DomainsConfig);
    }
    if (Cfg->SelfManagementConfig) {
        appConfig.MutableSelfManagementConfig()->CopyFrom(*Cfg->SelfManagementConfig);
    }
    if (Cfg->BridgeConfig) {
        appConfig.MutableBridgeConfig()->CopyFrom(*Cfg->BridgeConfig);
    }
    TString errorReason;
    auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
    const bool success = DeriveStorageConfig(appConfig, config.get(), &errorReason);
    Y_VERIFY_S(success, "failed to generate initial TStorageConfig: " << errorReason);
    TDistributedConfigKeeper::GenerateBridgeInitialState(*Cfg, config.get());
    TDistributedConfigKeeper::UpdateFingerprint(config.get());
    StorageConfig = std::move(config);

    YamlConfig = std::move(Cfg->YamlConfig);

    InferPDiskSlotCountSettings.CopyFrom(Cfg->BlobStorageConfig->GetInferPDiskSlotCountSettings());
    VDiskHeapAllocatorNumLeadingDisks = Cfg->BlobStorageConfig->GetVDiskHeapAllocatorNumLeadingDisks();
    VDiskFreshLogoBlobBTreeNumLeadingDisks = Cfg->BlobStorageConfig->GetVDiskFreshLogoBlobBTreeNumLeadingDisks();
    ui32 blobStorageConfigItem = NKikimrConsole::TConfigItem::BlobStorageConfigItem;
    Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
        new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest(blobStorageConfigItem));

    // Start a statically configured set
    if (Cfg->BlobStorageConfig->HasServiceSet()) {
        const auto& serviceSet = Cfg->BlobStorageConfig->GetServiceSet();
        if (serviceSet.GroupsSize()) {
            ApplyServiceSet(Cfg->BlobStorageConfig->GetServiceSet(), true, false, "initial");
        } else {
            Groups.try_emplace(0); // group is gonna be configured soon by DistributedConfigKeeper
        }
    }
    EstablishPipe();

    Send(GetNameserviceActorId(), new TEvInterconnect::TEvGetNode(LocalNodeId));
    Send(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes(true));

    if (Cfg->IsCacheEnabled()) {
        TActivationContext::Schedule(TDuration::Seconds(5), new IEventHandle(TEvPrivate::EvReadCache, 0, SelfId(), {}, nullptr, 0));
    }

    StartInvalidGroupProxy();

    StartDistributedConfigKeeper();

    HandleGroupPendingQueueTick();

    StartRequestReportingThrottler();
}

void TNodeWarden::HandleReadCache() {
    if (IgnoreCache) {
        return;
    }
    EnqueueSyncOp([this, cfg = Cfg](const TActorContext&) {
        TString data;
        std::exception_ptr ex;
        try {
            data = cfg->CacheAccessor->Read();
        } catch (...) {
            ex = std::current_exception();
        }

        return [=, this] {
            NKikimrBlobStorage::TNodeWardenCache proto;
            try {
                if (IgnoreCache) {
                    return;
                }

                if (ex) {
                    std::rethrow_exception(ex);
                } else if (!ParseCache(data, proto)) {
                    throw yexception() << "failed to parse node warden cache protobuf";
                }

                YDB_LOG_INFO_COMP(BS_NODE, "Bootstrap",
                    {"marker", "NW07"},
                    {"cache", proto});

                if (!proto.HasInstanceId() && !proto.HasAvailDomain() && !proto.HasServiceSet()) {
                    return;
                }

                Y_ABORT_UNLESS(proto.HasInstanceId());
                Y_ABORT_UNLESS(proto.HasAvailDomain() && proto.GetAvailDomain() == AvailDomainId);
                if (!InstanceId) {
                    InstanceId.emplace(proto.GetInstanceId());
                }

                ApplyCachedServiceSet(proto.GetServiceSet());
            } catch (...) {
                YDB_LOG_INFO_COMP(BS_NODE, "Bootstrap failed to fetch cache",
                    {"marker", "NW16"},
                    {"error", CurrentExceptionMessage()});
                // ignore exception
            }
        };
    });
}

void TNodeWarden::Handle(TEvInterconnect::TEvNodeInfo::TPtr ev) {
    if (const auto& node = ev->Get()->Node) {
        Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateUpdate(node->Location));
    }
}

void TNodeWarden::Handle(TEvInterconnect::TEvNodesInfo::TPtr ev) {
    NodeLocationMap.clear();
    for (const auto& info : ev->Get()->Nodes) {
        NodeLocationMap.emplace(info.NodeId, std::move(info.Location));
    }
    for (auto& [groupId, group] : Groups) {
        if (group.Info && group.Info->Type.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc) {
            group.NodeLayoutInfo = MakeIntrusive<TNodeLayoutInfo>(NodeLocationMap[LocalNodeId], group.Info, NodeLocationMap);
            if (group.ProxyId) {
                Send(group.ProxyId, new TEvBlobStorage::TEvConfigureProxy(group.Info, group.NodeLayoutInfo));
            }
        } else {
            group.NodeLayoutInfo.Reset();
        }
    }
    for (const auto& [groupId, _] : BridgeProxies) {
        SendBridgeReadLayouts(groupId);
    }
}

void TNodeWarden::Handle(NPDisk::TEvSlayResult::TPtr ev) {
    const NPDisk::TEvSlayResult &msg = *ev->Get();
    const TVSlotId vslotId(LocalNodeId, msg.PDiskId, msg.VSlotId);
    const auto it = SlayInFlight.find(vslotId);
    YDB_LOG_INFO_COMP(BS_NODE, "Handle(NPDisk::TEvSlayResult)",
        {"marker", "NW28"},
        {"msg", msg},
        {"expectedRound", it != SlayInFlight.end() ? std::make_optional(it->second.Round) : std::nullopt});
    if (it == SlayInFlight.end() || it->second.Round != msg.SlayOwnerRound) {
        return; // outdated response
    }
    switch (msg.Status) {
        case NKikimrProto::NOTREADY: {
            // Keep the short NOTREADY retry separate from the slower insurance retry scheduled by
            // IssueSlay. Both carry the current round, so whichever retry issues a new request first
            // makes the other timer stale.
            Schedule(TDuration::Seconds(1),
                new TEvPrivate::TEvRetrySlay(vslotId.NodeId, vslotId.PDiskId, vslotId.VDiskSlotId, it->second.Round,
                    TEvPrivate::TEvRetrySlay::EReason::NOTREADY));
            break;
        }

        case NKikimrProto::OK:
        case NKikimrProto::ALREADY: {
            const TSlayInFlight slay = it->second;
            SlayInFlight.erase(it);
            SendVDiskReport(vslotId, slay.VDiskId,
                slay.Action == ESlayAction::DESTROY
                    ? NKikimrBlobStorage::TEvControllerNodeReport::DESTROYED
                    : NKikimrBlobStorage::TEvControllerNodeReport::WIPED);
            if (const auto vdiskIt = LocalVDisks.find(vslotId); vdiskIt != LocalVDisks.end()) {
                TVDiskRecord& vdisk = vdiskIt->second;
                // start the current VDisk after the previous slot contents are gone; after a wipe, this waits for
                // the record BS_CONTROLLER sends in reply to the WIPED report
                StartLocalVDiskActor(vdisk);
            }
            break;
        }

        case NKikimrProto::CORRUPTED: // this branch doesn't really work
        case NKikimrProto::ERROR: {
            const TVDiskID vdiskId = it->second.VDiskId;
            SlayInFlight.erase(it);
            YDB_LOG_ERROR_COMP(BS_NODE, "Handle(NPDisk::TEvSlayResult) error",
                {"marker", "NW29"},
                {"msg", msg});
            SendVDiskReport(vslotId, vdiskId, NKikimrBlobStorage::TEvControllerNodeReport::OPERATION_ERROR);
            break;
        }

        case NKikimrProto::RACE:
            Y_ABORT("Unexpected# %s", msg.ToString().data());
            break;

        default:
            Y_ABORT("Unexpected status# %s", msg.ToString().data());
            break;
    };
}

void TNodeWarden::Handle(NPDisk::TEvShredPDiskResult::TPtr ev) {
    ProcessShredStatus(ev->Cookie, ev->Get()->ShredGeneration, ev->Get()->Status == NKikimrProto::OK ? std::nullopt :
        std::make_optional(TStringBuilder() << "failed to shred PDisk Status# " << NKikimrProto::EReplyStatus_Name(
        ev->Get()->Status)));
}

void TNodeWarden::Handle(NPDisk::TEvChangeExpectedSlotCountResult::TPtr ev) {
    const NPDisk::TEvChangeExpectedSlotCountResult &msg = *ev->Get();
    YDB_LOG_DEBUG_COMP(BS_NODE, "Handle(NPDisk::TEvChangeExpectedSlotCountResult)",
        {"marker", "NW108"},
        {"msg", msg});

    // For now, just log the result. In the future, we might want to track this or take action based on the result.
    if (msg.Status != NKikimrProto::OK) {
        YDB_LOG_ERROR_COMP(BS_NODE, "ChangeExpectedSlotCount failed",
            {"marker", "NW109"},
            {"status", msg.Status},
            {"errorReason", msg.ErrorReason});
    }
}

void TNodeWarden::Handle(TEvPrivate::TEvRetrySlay::TPtr& ev) {
    const auto *msg = ev->Get();
    const TVSlotId vslotId(msg->NodeId, msg->PDiskId, msg->VDiskSlotId);
    if (const auto it = SlayInFlight.find(vslotId);
            it != SlayInFlight.end() && it->second.Round == msg->Round) {
        switch (msg->Reason) {
            case TEvPrivate::TEvRetrySlay::EReason::NOTREADY:
                YDB_LOG_INFO_COMP(BS_NODE, "Retrying PDisk slay after NOTREADY",
                    {"marker", "NW111"},
                    {"VDiskId", it->second.VDiskId},
                    {"VSlotId", vslotId},
                    {"round", msg->Round});
                break;

            case TEvPrivate::TEvRetrySlay::EReason::UNCONFIRMED:
                YDB_LOG_WARN_COMP(BS_NODE, "Retrying unconfirmed PDisk slay",
                    {"marker", "NW111"},
                    {"VDiskId", it->second.VDiskId},
                    {"VSlotId", vslotId},
                    {"round", msg->Round});
                break;
        }
        IssueSlay(vslotId, it->second);
    }
}

void TNodeWarden::Handle(NPDisk::TEvShredPDisk::TPtr ev) {
    // the message has returned to sender -- PDisk was terminated before processing it; normally it must never happen,
    // because NodeWarden issues PoisonPill synchronously with removing PDisk from the LocalPDisks set
    ProcessShredStatus(ev->Cookie, ev->Get()->ShredGeneration, "PDisk has been terminated before it got shredded");
    Y_DEBUG_ABORT("unexpected case");
}

void TNodeWarden::ProcessShredStatus(ui64 cookie, ui64 generation, std::optional<TString> error) {
    const auto it = ShredInFlight.find(cookie);
    const std::optional<TPDiskKey> key = it != ShredInFlight.end() ? std::make_optional(it->second) : std::nullopt;
    if (it != ShredInFlight.end()) {
        ShredInFlight.erase(it);
    }

    const auto pdiskIt = key ? LocalPDisks.find(*key) : LocalPDisks.end();
    TPDiskRecord *pdisk = pdiskIt != LocalPDisks.end() ? &pdiskIt->second : nullptr;
    if (pdisk) {
        const size_t numErased = pdisk->ShredCookies.erase(cookie);
        Y_ABORT_UNLESS(numErased);
    }

    YDB_LOG_DEBUG_COMP(BS_SHRED, "Processing shred result from PDisk",
        {"marker", "BSSN00"},
        {"cookie", cookie},
        {"PDiskId", key},
        {"shredGeneration", generation},
        {"errorReason", error},
        {"shredGenerationIssued", pdisk ? pdisk->ShredGenerationIssued : std::nullopt});

    if (pdisk && generation == pdisk->ShredGenerationIssued) {
        if (error) {
            pdisk->ShredState.emplace<TString>(std::move(*error));
        } else {
            pdisk->ShredState.emplace<ui64>(generation);
        }
        SendPDiskReport(key->PDiskId, NKikimrBlobStorage::TEvControllerNodeReport::PD_SHRED, pdisk->ShredState);
    }
}

void TNodeWarden::PersistConfig(std::optional<TString> mainYaml, ui64 mainYamlVersion, std::optional<TString> storageYaml,
        std::optional<ui64> storageYamlVersion) {
    if (!Cfg->ConfigDirPath) {
        // no storage directory specified
        return;
    } else if (auto *appData = AppData(); appData->DynamicNameserviceConfig &&
            appData->DynamicNameserviceConfig->MaxStaticNodeId < LocalNodeId) {
        // this is a dynamic node
        return;
    }

    auto escape = [&](auto& value) { return value ? std::make_optional('"' + EscapeC(*value) + '"') : std::nullopt; };

    YDB_LOG_DEBUG_COMP(BS_NODE, "Persisting new configurations",
        {"marker", "NW63"},
        {"mainYaml", escape(mainYaml)},
        {"mainYamlVersion", mainYamlVersion},
        {"storageYaml", escape(storageYaml)},
        {"storageYamlVersion", storageYamlVersion},
        {"yamlConfig", YamlConfig});

    const bool updateMain = mainYaml && (!YamlConfig || !YamlConfig->HasMainConfigVersion() ||
        YamlConfig->GetMainConfigVersion() < mainYamlVersion);

    const bool updateStorage = !storageYamlVersion || // delete storage config file in single-config mode
        storageYaml && (!YamlConfig || !YamlConfig->HasStorageConfigVersion() ||
        YamlConfig->GetStorageConfigVersion() < storageYamlVersion);

    if (!updateMain && !updateStorage) {
        return; // nothing to do
    }

    struct TSaveContext {
        TString ConfigDirPath;
        std::optional<TString> MainYaml;
        ui64 MainYamlVersion;
        std::optional<TString> StorageYaml;
        std::optional<ui64> StorageYamlVersion;
        bool UpdateMain;
        bool UpdateStorage;
        bool DeleteStorage;
        ui64 SaveConfigCookie; // the one of this configuration, a newer configuration makes its retry obsolete
    };

    auto saveCtx = std::make_shared<TSaveContext>(TSaveContext{
        .ConfigDirPath = Cfg->ConfigDirPath,
        .MainYaml = std::move(mainYaml),
        .MainYamlVersion = mainYamlVersion,
        .StorageYaml = std::move(storageYaml),
        .StorageYamlVersion = storageYamlVersion,
        .UpdateMain = updateMain,
        .UpdateStorage = updateStorage,
        .DeleteStorage = !storageYamlVersion,
        // every save, whoever asks for it, makes the retries of the earlier ones obsolete
        .SaveConfigCookie = ++ExpectedSaveConfigCookie,
    });

    EnqueueSyncOp([this, saveCtx](const TActorContext&) {
        bool success = true;
        try {
            MakePathIfNotExist(saveCtx->ConfigDirPath.c_str());
        } catch (const yexception& e) {
            YDB_LOG_ERROR_COMP(BS_NODE, "Failed to create config store path",
                {"marker", "NW91"},
                {"error", e.what()});
            success = false;
        }

        auto saveConfig = [&](const TString& yaml, const TString& configFileName) -> bool {
            try {
                TString tempPath = TStringBuilder() << saveCtx->ConfigDirPath << "/temp_" << configFileName;
                TString configPath = TStringBuilder() << saveCtx->ConfigDirPath << "/" << configFileName;

                {
                    TFileOutput tempFile(tempPath);
                    tempFile << yaml;
                    tempFile.Flush();
                    if (Chmod(tempPath.c_str(), S_IRUSR | S_IRGRP | S_IROTH) != 0) {
                        YDB_LOG_ERROR_COMP(BS_NODE, "Failed to set permissions for temporary file",
                            {"marker", "NW92"},
                            {"error", LastSystemErrorText()});
                        success = false;
                        return false;
                    }
                }

                if (!NFs::Rename(tempPath, configPath)) {
                    YDB_LOG_ERROR_COMP(BS_NODE, "Failed to rename temporary file",
                        {"marker", "NW53"},
                        {"error", LastSystemErrorText()});
                    success = false;
                    return false;
                }
                return true;
            } catch (const std::exception& e) {
                YDB_LOG_ERROR_COMP(BS_NODE, "Failed to save config file",
                    {"marker", "NW93"},
                    {"error", e.what()});
                success = false;
                return false;
            }
        };

        if (success && saveCtx->UpdateMain) {
            success = saveConfig(*saveCtx->MainYaml, YamlConfigFileName);
            if (success) {
                YDB_LOG_INFO_COMP(BS_NODE, "Yaml config saved",
                    {"marker", "NW94"});
            }
        }

        if (saveCtx->DeleteStorage) {
            // the storage YAML goes away only with the new main YAML in place, the old one relies on it
            if (success) {
                // failing to delete it is retried as failing to save is
                std::error_code error;
                std::filesystem::remove(std::filesystem::path(saveCtx->ConfigDirPath.c_str()) / StorageConfigFileName,
                    error);
                if (error) {
                    YDB_LOG_ERROR_COMP(BS_NODE, "Failed to delete storage config file",
                        {"marker", "NW96"},
                        {"error", error.message()});
                    success = false;
                }
            }
        } else if (success && saveCtx->UpdateStorage) {
            success = saveConfig(*saveCtx->StorageYaml, StorageConfigFileName);
            if (success) {
                YDB_LOG_INFO_COMP(BS_NODE, "Storage config saved",
                    {"marker", "NW95"});
            }
        }

        return [this, saveCtx, success]() {
            if (success) {
                if (!YamlConfig) {
                    YamlConfig.emplace();
                }
                if (saveCtx->UpdateMain) {
                    YamlConfig->SetMainConfig(*saveCtx->MainYaml);
                    YamlConfig->SetMainConfigVersion(saveCtx->MainYamlVersion);
                }
                if (saveCtx->DeleteStorage) {
                    YamlConfig->ClearStorageConfig();
                    YamlConfig->ClearStorageConfigVersion();
                } else if (saveCtx->UpdateStorage) {
                    YamlConfig->SetStorageConfig(*saveCtx->StorageYaml);
                    YamlConfig->SetStorageConfigVersion(*saveCtx->StorageYamlVersion);
                }
                ConfigSaveTimer.Reset();
            } else {
                TActivationContext::Schedule(ConfigSaveTimer.Next(), new IEventHandle(
                    SelfId(), {}, new TEvPrivate::TEvRetrySaveConfig(std::move(saveCtx->MainYaml), saveCtx->MainYamlVersion,
                    std::move(saveCtx->StorageYaml), saveCtx->StorageYamlVersion), 0, saveCtx->SaveConfigCookie));
            }
        };
    });
}

void TNodeWarden::Handle(TEvRegisterPDiskLoadActor::TPtr ev) {
    Send(ev.Get()->Sender, new TEvRegisterPDiskLoadActorResult(NextLocalPDiskInitOwnerRound()));
}

void TNodeWarden::Handle(TEvBlobStorage::TEvControllerNodeServiceSetUpdate::TPtr ev) {
    auto& record = ev->Get()->Record;

    YDB_LOG_DEBUG_COMP(BS_NODE, "TEvControllerNodeServiceSetUpdate",
        {"marker", "NW52"},
        {"record", record});

    if (record.HasAvailDomain() && record.GetAvailDomain() != AvailDomainId) {
        // AvailDomain may arrive unset
        YDB_LOG_DEBUG_FAIL("unexpected AvailDomain from BS_CONTROLLER",
            {"marker", "NW02"},
            {"Msg", record},
            {"AvailDomainId", AvailDomainId});
        return;
    }
    if (record.HasInstanceId()) {
        if (record.GetInstanceId() != InstanceId.value_or(record.GetInstanceId())) {
            YDB_LOG_DEBUG_FAIL("unexpected/unset InstanceId from BS_CONTROLLER",
                {"marker", "NW14"},
                {"Msg", record},
                {"InstanceId", InstanceId});
            return;
        }
        InstanceId.emplace(record.GetInstanceId());
    }

    if (record.GetComprehensive() && !RegisteredAtController) { // this is the response to RegisterNode
        OnRegisteredAtController();
    }

    if (record.HasServiceSet() || record.GetComprehensive()) {
        const bool comprehensive = record.GetComprehensive();
        IgnoreCache |= comprehensive;
        YDB_LOG_DEBUG_COMP(BS_NODE, "Handle(TEvBlobStorage::TEvControllerNodeServiceSetUpdate)",
            {"marker", "NW17"},
            {"msg", record});
        ApplyControllerServiceSet(record.GetServiceSet(), comprehensive);
    }

    bool syncersChanged = false;
    for (const auto& item : record.GetGroupMetadata()) {
        const ui32 groupId = item.GetGroupId();
        const ui32 generation = item.GetCurrentGeneration();
        if (const auto it = Groups.find(groupId); it != Groups.end() && it->second.MaxKnownGeneration < generation) {
            syncersChanged |= ApplyGroupInfo(groupId, generation, nullptr, false, false);
        }
    }
    if (syncersChanged) {
        UpdateSyncerCounters();
    }

    if (record.HasShredRequest()) {
        const auto& request = record.GetShredRequest();
        const ui64 generation = request.GetShredGeneration();
        for (ui32 pdiskId : request.GetPDiskIds()) {
            const TPDiskKey key(LocalNodeId, pdiskId);
            if (const auto it = LocalPDisks.find(key); it != LocalPDisks.end()) {
                TPDiskRecord& pdisk = it->second;

                auto issueShredRequestToPDisk = [&] {
                    const ui64 cookie = ++LastShredCookie;
                    ShredInFlight.emplace(cookie, key);
                    pdisk.ShredCookies.emplace(cookie, generation);

                    const TActorId actorId = SelfId();
                    auto ev = std::make_unique<NPDisk::TEvShredPDisk>(generation);
                    TActivationContext::Send(new IEventHandle(MakeBlobStoragePDiskID(LocalNodeId, pdiskId), SelfId(),
                        ev.release(), IEventHandle::FlagForwardOnNondelivery, cookie, &actorId));
                    pdisk.ShredGenerationIssued.emplace(generation);

                    YDB_LOG_DEBUG_COMP(BS_SHRED, "Sending shred query to PDisk",
                        {"marker", "BSSN01"},
                        {"cookie", cookie},
                        {"PDiskId", key},
                        {"shredGeneration", generation});
                };

                if (pdisk.ShredGenerationIssued == generation) {
                    std::visit(TOverloaded{
                        [&](std::monostate&) {
                            // shredding is in progress, do nothing
                        },
                        [&](ui64& generation) {
                            // shredding has already completed for this generation, report it
                            SendPDiskReport(pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::PD_SHRED, generation);
                        },
                        [&](TString& /*aborted*/) {
                            // shredding finished with error last time, restart
                            issueShredRequestToPDisk();
                        }
                    }, pdisk.ShredState);
                } else if (pdisk.ShredGenerationIssued < generation) {
                    issueShredRequestToPDisk();
                } else {
                    SendPDiskReport(pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::PD_SHRED, "obsolete generation");
                }
            } else {
                SendPDiskReport(pdiskId, NKikimrBlobStorage::TEvControllerNodeReport::PD_SHRED, "PDisk not found");
            }
        }
    }

    if (record.HasYamlConfig()) {
        auto& yaml = *record.MutableYamlConfig();

        if (yaml.HasCompressedMainConfig()) {
            Y_DEBUG_ABORT_UNLESS(!yaml.HasMainConfig());
            yaml.SetMainConfig(NYamlConfig::DecompressYamlString(yaml.GetCompressedMainConfig()));
            yaml.ClearCompressedMainConfig();
        }

        if (yaml.HasCompressedStorageConfig()) {
            Y_DEBUG_ABORT_UNLESS(!yaml.HasStorageConfig());
            yaml.SetStorageConfig(NYamlConfig::DecompressYamlString(yaml.GetCompressedStorageConfig()));
            yaml.ClearCompressedStorageConfig();
        }

        PersistConfig(yaml.HasMainConfig() ? std::make_optional(yaml.GetMainConfig()) : std::nullopt,
            yaml.GetMainConfigVersion(),
            yaml.HasStorageConfig() ? std::make_optional(yaml.GetStorageConfig()) : std::nullopt,
            yaml.HasStorageConfigVersion() ? std::make_optional(yaml.GetStorageConfigVersion()) : std::nullopt);
    }

    if (record.HasControllerGeneration() && record.GetControllerGeneration() < ControllerGeneration) {
        // the current BSC doesn't know about this and wouldn't correct the node until something changes for it
        YDB_LOG_INFO_COMP(BS_NODE, "ignoring syncers and share from a previous BS_CONTROLLER instance",
            {"marker", "NW106"},
            {"generation", record.GetControllerGeneration()},
            {"currentGeneration", ControllerGeneration});
        return;
    }
    ControllerGeneration = Max(ControllerGeneration, record.GetControllerGeneration());

    if (record.HasBridgeSyncNodeRateBytesPerSecond()) {
        SyncRateControllerLimit = record.GetBridgeSyncNodeRateBytesPerSecond();
        UpdateSyncRateQuoter();
    } else if (record.GetComprehensive() && !record.GetKeepBridgeSyncNodeRate() && SyncRateControllerLimit) {
        // this BSC doesn't support shares and won't ever update the one got from a newer instance
        SyncRateControllerLimit = 0;
        UpdateSyncRateQuoter();
    }

    if (record.GetUpdateSyncers()) {
        ApplyWorkingSyncers(record);
    }
    ApplyStandbySeals(record);
}

void TNodeWarden::SendDropDonorQuery(ui32 nodeId, ui32 pdiskId, ui32 vslotId, const TVDiskID& vdiskId, TDuration backoff) {
    YDB_LOG_NOTICE_COMP(BS_NODE, "SendDropDonorQuery",
        {"marker", "NW87"},
        {"nodeId", nodeId},
        {"PDiskId", pdiskId},
        {"VSlotId", vslotId},
        {"VDiskId", vdiskId});
    if (TGroupID groupId(vdiskId.GroupID); groupId.ConfigurationType() == EGroupConfigurationType::Static) {
        auto ev = std::make_unique<TEvNodeConfigInvokeOnRoot>();
        auto *record = &ev->Record;
        auto *cmd = record->MutableDropDonor();
        VDiskIDFromVDiskID(vdiskId, cmd->MutableVDiskId());
        auto *slot = cmd->MutableVSlotId();
        slot->SetNodeId(nodeId);
        slot->SetPDiskId(pdiskId);
        slot->SetVSlotId(vslotId);
        const ui64 cookie = NextInvokeCookie++;
        if (backoff != TDuration::Zero()) {
            TActivationContext::Schedule(backoff, new IEventHandle(DistributedConfigKeeperId, SelfId(), ev.release(), 0, cookie));
        } else {
            Send(DistributedConfigKeeperId, ev.release(), 0, cookie);
        }
        InvokeCallbacks.emplace(cookie, [=, this](TEvNodeConfigInvokeOnRootResult& msg) {
            if (msg.Record.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                for (const auto& vdisk : StorageConfig->GetBlobStorageConfig().GetServiceSet().GetVDisks()) {
                    const TVDiskID currentVDiskId = VDiskIDFromVDiskID(vdisk.GetVDiskID());
                    const auto& loc = vdisk.GetVDiskLocation();
                    if (currentVDiskId.SameExceptGeneration(vdiskId) &&
                            (currentVDiskId.GroupGeneration == vdiskId.GroupGeneration || !vdiskId.GroupGeneration) &&
                            loc.GetNodeID() == nodeId && loc.GetPDiskID() == pdiskId &&
                            loc.GetVDiskSlotID() == vslotId) {
                        SendDropDonorQuery(nodeId, pdiskId, vslotId, vdiskId, TDuration::Seconds(3));
                        break;
                    }
                }
            }
        });
    } else {
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        auto& record = ev->Record;
        auto *request = record.MutableRequest();
        auto *cmd = request->AddCommand()->MutableDropDonorDisk();
        auto *p = cmd->MutableVSlotId();
        p->SetNodeId(nodeId);
        p->SetPDiskId(pdiskId);
        p->SetVSlotId(vslotId);
        VDiskIDFromVDiskID(vdiskId, cmd->MutableVDiskId());
        SendToController(std::move(ev));
    }
}

void TNodeWarden::SendVDiskReport(TVSlotId vslotId, const TVDiskID &vDiskId,
        NKikimrBlobStorage::TEvControllerNodeReport::EVDiskPhase phase, TDuration backoff) {
    YDB_LOG_DEBUG_COMP(BS_NODE, "SendVDiskReport",
        {"marker", "NW32"},
        {"VSlotId", vslotId},
        {"VDiskId", vDiskId},
        {"phase", phase});

    if (TGroupID groupId(vDiskId.GroupID); groupId.ConfigurationType() == EGroupConfigurationType::Static &&
            phase == NKikimrBlobStorage::TEvControllerNodeReport::DESTROYED) {
        auto ev = std::make_unique<TEvNodeConfigInvokeOnRoot>();
        auto *record = &ev->Record;
        auto *cmd = record->MutableStaticVDiskSlain();
        VDiskIDFromVDiskID(vDiskId, cmd->MutableVDiskId());
        auto *slot = cmd->MutableVSlotId();
        slot->SetNodeId(vslotId.NodeId);
        slot->SetPDiskId(vslotId.PDiskId);
        slot->SetVSlotId(vslotId.VDiskSlotId);
        const ui64 cookie = NextInvokeCookie++;
        if (backoff != TDuration::Zero()) {
            TActivationContext::Schedule(backoff, new IEventHandle(DistributedConfigKeeperId, SelfId(), ev.release(), 0, cookie));
        } else {
            Send(DistributedConfigKeeperId, ev.release(), 0, cookie);
        }
        InvokeCallbacks.emplace(cookie, [=, this](TEvNodeConfigInvokeOnRootResult& msg) {
            if (msg.Record.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                for (const auto& vdisk : StorageConfig->GetBlobStorageConfig().GetServiceSet().GetVDisks()) {
                    const TVDiskID currentVDiskId = VDiskIDFromVDiskID(vdisk.GetVDiskID());
                    const auto& loc = vdisk.GetVDiskLocation();
                    if (currentVDiskId == vDiskId && loc.GetNodeID() == vslotId.NodeId &&
                            loc.GetPDiskID() == vslotId.PDiskId &&
                            loc.GetVDiskSlotID() == vslotId.VDiskSlotId &&
                            vdisk.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY) {
                        SendVDiskReport(vslotId, vDiskId, phase, TDuration::Seconds(3));
                        break;
                    }
                }
            }
        });
    } else {
        auto report = std::make_unique<TEvBlobStorage::TEvControllerNodeReport>(vslotId.NodeId);
        auto *vReport = report->Record.AddVDiskReports();
        auto *id = vReport->MutableVSlotId();
        id->SetNodeId(vslotId.NodeId);
        id->SetPDiskId(vslotId.PDiskId);
        id->SetVSlotId(vslotId.VDiskSlotId);
        VDiskIDFromVDiskID(vDiskId, vReport->MutableVDiskId());
        vReport->SetPhase(phase);
        SendToController(std::move(report));
    }
}

void TNodeWarden::Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
    if (auto nh = InvokeCallbacks.extract(ev->Cookie)) {
        nh.mapped()(*ev->Get());
    }
}

void TNodeWarden::Handle(TEvBlobStorage::TEvAskWardenRestartPDisk::TPtr ev) {
    auto pdiskId = ev->Get()->PDiskId;
    auto requestCookie = ev->Cookie;

    for (auto it = PDiskRestartRequests.begin(); it != PDiskRestartRequests.end(); it++) {
        if (it->second == pdiskId) {
            const TActorId actorId = MakeBlobStoragePDiskID(LocalNodeId, pdiskId);

            Cfg->PDiskKey.Initialize();
            Send(actorId, new TEvBlobStorage::TEvAskWardenRestartPDiskResult(pdiskId, Cfg->PDiskKey, false, nullptr, "Restart already requested"));

            return;
        }
    }

    PDiskRestartRequests[requestCookie] = pdiskId;

    AskBSCToRestartPDisk(pdiskId, ev->Get()->IgnoreChecks, requestCookie);
}

void TNodeWarden::Handle(TEvBlobStorage::TEvNotifyWardenPDiskRestarted::TPtr ev) {
    OnPDiskRestartFinished(ev->Get()->PDiskId, ev->Get()->Status);
}

void TNodeWarden::Handle(TEvBlobStorage::TEvControllerConfigRequest::TPtr ev) {
    const ui64 cookie = NextConfigCookie++;
    UnfinishedRequests[cookie].CopyFrom(ev->Get()->Record);
    ConfigInFlight.emplace(cookie, [this, cookie = cookie, origSender = ev->Sender, origCookie = ev->Cookie](
            TEvBlobStorage::TEvControllerConfigResponse *ev) {
        if (ev) {
            Send(origSender, ev, 0, origCookie);
            UnfinishedRequests.erase(cookie);
        }
    });
    SendToController(std::unique_ptr<IEventBase>(ev->ReleaseBase().Release()), cookie);
}

void TNodeWarden::Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr ev) {
    if (auto nh = ConfigInFlight.extract(ev->Cookie)) {
        nh.mapped()(ev->Get());
    }
}

void TNodeWarden::SendUnfinishedRequests() {
    for (const auto& [cookie, record] : UnfinishedRequests) {
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        ev->Record.CopyFrom(record);
        SendToController(std::move(ev), cookie);
    }
}

void TNodeWarden::Handle(TEvBlobStorage::TEvControllerUpdateDiskStatus::TPtr ev) {
    YDB_LOG_TRACE_COMP(BS_NODE, "Handle(TEvBlobStorage::TEvControllerUpdateDiskStatus)",
        {"marker", "NW38"});

    auto differs = [](const auto& updated, const auto& current) {
        TString xUpdated, xCurrent;
        bool success = updated.SerializeToString(&xUpdated);
        Y_ABORT_UNLESS(success);
        success = current.SerializeToString(&xCurrent);
        Y_ABORT_UNLESS(success);
        return xUpdated != xCurrent;
    };

    auto& record = ev->Get()->Record;

    std::unique_ptr<TEvBlobStorage::TEvControllerUpdateDiskStatus> updateDiskStatus;
    bool spaceColorWorsened = false;

    for (const NKikimrBlobStorage::TVDiskMetrics& m : record.GetVDisksMetrics()) {
        Y_ABORT_UNLESS(m.HasVSlotId());
        const TVSlotId vslotId(m.GetVSlotId());
        if (const auto it = LocalVDisks.find(vslotId); it != LocalVDisks.end()) {
            TVDiskRecord& vdisk = it->second;

            // VDisk reports changes of its space color with increasing sequence numbers, and once it has done so, its
            // color in periodic PDisk metrics is ignored: such a snapshot may have been taken before a change VDisk
            // has already reported, and still be delivered after it
            const NKikimrBlobStorage::TVDiskMetrics *source = &m;
            NKikimrBlobStorage::TVDiskMetrics withoutColor;
            if (const ui64 sequence = record.GetVDiskSpaceSequence()) {
                if (sequence <= vdisk.LastSpaceSequence) {
                    continue; // an outdated report delivered after a newer one
                }
                vdisk.LastSpaceSequence = sequence;
            } else if (vdisk.LastSpaceSequence && m.HasStatusFlags()) {
                withoutColor.CopyFrom(m);
                withoutColor.ClearStatusFlags();
                source = &withoutColor;
            }

            if (vdisk.VDiskMetrics) {
                auto& current = *vdisk.VDiskMetrics;
                NKikimrBlobStorage::TVDiskMetrics updated(current);
                updated.MergeFrom(*source);
                if (differs(updated, current)) {
                    // space color getting worse is reported to BSC immediately, not waiting for the timer
                    spaceColorWorsened |= StatusFlagToSpaceColor(updated.GetStatusFlags()) >
                        StatusFlagToSpaceColor(current.GetStatusFlags());
                    current.Swap(&updated);
                    VDisksWithUnreportedMetrics.PushBack(&vdisk);
                }
            } else {
                if (!updateDiskStatus) {
                    updateDiskStatus.reset(new TEvBlobStorage::TEvControllerUpdateDiskStatus);
                }
                auto *item = updateDiskStatus->Record.AddVDisksMetrics();
                item->CopyFrom(*source);
                SetCurrentVDiskId(vdisk, item);
                vdisk.VDiskMetrics.emplace(*source);
            }
        }
    }

    for (const NKikimrBlobStorage::TPDiskMetrics& m : record.GetPDisksMetrics()) {
        Y_ABORT_UNLESS(m.HasPDiskId());
        if (const auto it = LocalPDisks.find({LocalNodeId, m.GetPDiskId()}); it != LocalPDisks.end()) {
            TPDiskRecord& pdisk = it->second;
            if (pdisk.PDiskMetrics) {
                auto& current = *pdisk.PDiskMetrics;
                if (differs(m, current)) {
                    current.CopyFrom(m);
                    PDisksWithUnreportedMetrics.PushBack(&pdisk);
                }
            } else {
                if (!updateDiskStatus) {
                    updateDiskStatus.reset(new TEvBlobStorage::TEvControllerUpdateDiskStatus);
                }
                updateDiskStatus->Record.AddPDisksMetrics()->CopyFrom(m);
                pdisk.PDiskMetrics.emplace(m);
            }
        }
    }

    if (updateDiskStatus) {
        updateDiskStatus->Record.SetMetricsSequence(++MetricsSequence);
        SendToController(std::move(updateDiskStatus));
    }
    if (spaceColorWorsened) {
        SendDiskMetrics(true);
    }
}

void TNodeWarden::Handle(TEvBlobStorage::TEvControllerGroupMetricsExchange::TPtr ev) {
    SendToController(std::unique_ptr<IEventBase>(ev->Release().Release()), ev->Cookie, ev->Sender);
}

void TNodeWarden::Handle(TEvPrivate::TEvSendDiskMetrics::TPtr&) {
    YDB_LOG_TRACE_COMP(BS_NODE, "Handle(TEvPrivate::TEvSendDiskMetrics)",
        {"marker", "NW39"});
    SendDiskMetrics(true);
    ReportLatencies();
    NotifySyncersProgress();
    Schedule(TDuration::Seconds(10), new TEvPrivate::TEvSendDiskMetrics());
}

void TNodeWarden::Handle(TEvPrivate::TEvUpdateNodeDrives::TPtr&) {
    YDB_LOG_TRACE_COMP(BS_NODE, "Handle(TEvPrivate::UpdateNodeDrives)",
        {"marker", "NW88"});
    EnqueueSyncOp([this] (const TActorContext&) {
        auto drives = ListLocalDrives();

        return [this, drives = std::move(drives)] () {
            if (drives != WorkingLocalDrives) {
                SendToController(std::make_unique<TEvBlobStorage::TEvControllerUpdateNodeDrives>(LocalNodeId, drives));
                WorkingLocalDrives = std::move(drives);
            }
        };
    });
    Schedule(TDuration::Seconds(10), new TEvPrivate::TEvUpdateNodeDrives());
}

void TNodeWarden::Handle(TEvPrivate::TEvRetrySaveConfig::TPtr& ev) {
    YDB_LOG_TRACE_COMP(BS_NODE, "Handle(TEvRetrySaveConfig)",
        {"marker", "NW97"});
    if (ev->Cookie == ExpectedSaveConfigCookie) {
        auto *msg = ev->Get();
        PersistConfig(std::move(msg->MainYaml), msg->MainYamlVersion, std::move(msg->StorageYaml), msg->StorageYamlVersion);
    }
}

void TNodeWarden::Handle(TEvPrivate::TEvUpdateStats::TPtr&) {
    ExpireS3EndpointHandoffs();
    const bool useFixedVDiskSlotSize = UseFixedVDiskSlotSize;
    if (useFixedVDiskSlotSize != UseFixedVDiskSlotSizeCached) {
        UseFixedVDiskSlotSizeCached = useFixedVDiskSlotSize;
        UpdatePDiskSettings();
    }
    DsProxyPerPoolCounters->UpdateAll();
    Schedule(TDuration::Seconds(1), new TEvPrivate::TEvUpdateStats());
}

void TNodeWarden::SetCurrentVDiskId(const TVDiskRecord& vdisk, NKikimrBlobStorage::TVDiskMetrics *metrics) {
    // BS_CONTROLLER matches metrics to VSlots by VDiskId including the generation; the one that came with the metrics
    // may be outdated right after the group gets reconfigured, which would make BS_CONTROLLER drop the metrics until
    // VDisk reports again, so the current one is used -- the same as in VDisk status reports
    VDiskIDFromVDiskID(vdisk.GetVDiskId(), metrics->MutableVDiskId());
}

void TNodeWarden::SendDiskMetrics(bool reportMetrics) {
    YDB_LOG_TRACE_COMP(BS_NODE, "SendDiskMetrics",
        {"marker", "NW45"},
        {"reportMetrics", reportMetrics});

    auto ev = std::make_unique<TEvBlobStorage::TEvControllerUpdateDiskStatus>();
    auto& record = ev->Record;

    if (reportMetrics) {
        for (auto& vdisk : std::exchange(VDisksWithUnreportedMetrics, {})) {
            Y_ABORT_UNLESS(vdisk.VDiskMetrics);
            auto *item = record.AddVDisksMetrics();
            item->CopyFrom(*vdisk.VDiskMetrics);
            SetCurrentVDiskId(vdisk, item);
        }
        for (auto& pdisk : std::exchange(PDisksWithUnreportedMetrics, {})) {
            Y_ABORT_UNLESS(pdisk.PDiskMetrics);
            record.AddPDisksMetrics()->CopyFrom(*pdisk.PDiskMetrics);
        }
    }

    FillInVDiskStatus(record.MutableVDiskStatus(), false);

    if (record.VDisksMetricsSize() || record.PDisksMetricsSize() || record.VDiskStatusSize()) { // anything to report?
        record.SetMetricsSequence(++MetricsSequence);
        SendToController(std::move(ev));
    }
}

void TNodeWarden::UpdatePDiskSettings() {
    for (auto& [key, localPDisk] : LocalPDisks) {
        TIntrusivePtr<TPDiskConfig> newPDiskConfig = CreatePDiskConfig(
            localPDisk.Record, &localPDisk.PDiskConfigWarning);
        ui32 newExpectedSlotCount = newPDiskConfig->ExpectedSlotCount;
        ui32 newSlotSizeInUnits = newPDiskConfig->SlotSizeInUnits;
        ui64 newExpectedSlotSize = newPDiskConfig->ExpectedSlotSize;

        if (newExpectedSlotCount != localPDisk.ExpectedSlotCount ||
                newSlotSizeInUnits != localPDisk.SlotSizeInUnits ||
                newExpectedSlotSize != localPDisk.ExpectedSlotSize) {
            YDB_LOG_DEBUG_COMP(BS_NODE, "SendChangeExpectedSlotCount after settings update",
                {"marker", "NW112"},
                {"PDiskId", key.PDiskId},
                {"expectedSlotCount", newExpectedSlotCount},
                {"slotSizeInUnits", newSlotSizeInUnits},
                {"expectedSlotSize", newExpectedSlotSize});

            const TActorId pdiskActorId = MakeBlobStoragePDiskID(LocalNodeId, key.PDiskId);
            Send(pdiskActorId, new NPDisk::TEvChangeExpectedSlotCount(
                newExpectedSlotCount, newSlotSizeInUnits, newExpectedSlotSize));

            localPDisk.ExpectedSlotCount = newExpectedSlotCount;
            localPDisk.SlotSizeInUnits = newSlotSizeInUnits;
            localPDisk.ExpectedSlotSize = newExpectedSlotSize;
        }
    }
}

void TNodeWarden::Handle(TEvStatusUpdate::TPtr ev) {
    YDB_LOG_DEBUG_COMP(BS_NODE, "Handle(TEvStatusUpdate)",
        {"marker", "NW47"});
    auto *msg = ev->Get();
    const TVSlotId vslotId(msg->NodeId, msg->PDiskId, msg->VSlotId);
    if (const auto it = LocalVDisks.find(vslotId); it != LocalVDisks.end() && (it->second.Status != msg->Status ||
            it->second.OnlyPhantomsRemain != msg->OnlyPhantomsRemain)) {
        auto& vdisk = it->second;
        vdisk.Status = msg->Status;
        vdisk.OnlyPhantomsRemain = msg->OnlyPhantomsRemain;
        VDiskStatusChanged = true;

        if (msg->Status == NKikimrBlobStorage::EVDiskStatus::READY && vdisk.WhiteboardVDiskId) {
            Send(WhiteboardId, new NNodeWhiteboard::TEvWhiteboard::TEvVDiskDropDonors(*vdisk.WhiteboardVDiskId,
                vdisk.WhiteboardInstanceGuid, NNodeWhiteboard::TEvWhiteboard::TEvVDiskDropDonors::TDropAllDonors()));
        }

        if (vdisk.Status == NKikimrBlobStorage::EVDiskStatus::READY && vdisk.RuntimeData) {
            const auto& r = vdisk.RuntimeData;
            const auto& info = r->GroupInfo;

            if (const ui32 groupId = info->GroupID.GetRawId(); TGroupID(groupId).ConfigurationType() == EGroupConfigurationType::Static) {
                for (const auto& item : StorageConfig->GetBlobStorageConfig().GetServiceSet().GetVDisks()) {
                    const TVDiskID vdiskId = VDiskIDFromVDiskID(item.GetVDiskID());
                    if (vdiskId.GroupID.GetRawId() == groupId && info->GetTopology().GetOrderNumber(vdiskId) == r->OrderNumber &&
                            item.HasDonorMode() && item.GetEntityStatus() != NKikimrBlobStorage::EEntityStatus::DESTROY) {
                        SendDropDonorQuery(vslotId.NodeId, vslotId.PDiskId, vslotId.VDiskSlotId, TVDiskID(TGroupId::FromValue(groupId), 0,
                            info->GetVDiskId(r->OrderNumber)));
                        break;
                    }
                }
            }
        }
    }
}

void TNodeWarden::Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr /*ev*/)
{}

void TNodeWarden::Handle(NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionResponse::TPtr /*ev*/)
{}

void TNodeWarden::Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr ev) {
    auto& record = ev->Get()->Record;
    if (record.HasConfig() && record.GetConfig().HasBlobStorageConfig()) {
        const auto& bsConfig = record.GetConfig().GetBlobStorageConfig();
        ApplyReplBrokerConfig(bsConfig.GetServiceSet().GetReplBrokerConfig());
        VDiskHeapAllocatorNumLeadingDisks = bsConfig.GetVDiskHeapAllocatorNumLeadingDisks();
        VDiskFreshLogoBlobBTreeNumLeadingDisks = bsConfig.GetVDiskFreshLogoBlobBTreeNumLeadingDisks();
        const auto& inferSettings = bsConfig.GetInferPDiskSlotCountSettings();
        auto equals = ::google::protobuf::util::MessageDifferencer::Equals;
        if (!equals(InferPDiskSlotCountSettings, inferSettings)) {
            InferPDiskSlotCountSettings.CopyFrom(inferSettings);
            UpdatePDiskSettings();
        }
    }
    Send(ev->Sender, new NConsole::TEvConsole::TEvConfigNotificationResponse(record), 0, ev->Cookie);
}

void TNodeWarden::FillInVDiskStatus(google::protobuf::RepeatedPtrField<NKikimrBlobStorage::TVDiskStatus> *pb, bool initial) {
    for (auto& [vslotId, vdisk] : LocalVDisks) {
        if (vdisk.RuntimeData && vdisk.RuntimeData->DDisk) {
            continue; // do not report DDisks here
        }

        const NKikimrBlobStorage::EVDiskStatus status = vdisk.RuntimeData
            ? vdisk.Status
            : NKikimrBlobStorage::EVDiskStatus::ERROR;

        const bool onlyPhantomsRemain = status == NKikimrBlobStorage::EVDiskStatus::REPLICATING ? vdisk.OnlyPhantomsRemain : false;

        if (initial || status != vdisk.ReportedVDiskStatus || onlyPhantomsRemain != vdisk.ReportedOnlyPhantomsRemain) {
            auto *item = pb->Add();
            VDiskIDFromVDiskID(vdisk.GetVDiskId(), item->MutableVDiskId());
            item->SetNodeId(vslotId.NodeId);
            item->SetPDiskId(vslotId.PDiskId);
            item->SetVSlotId(vslotId.VDiskSlotId);
            item->SetPDiskGuid(vdisk.Config.GetVDiskLocation().GetPDiskGuid());
            item->SetStatus(status);
            item->SetOnlyPhantomsRemain(onlyPhantomsRemain);
            vdisk.ReportedVDiskStatus = status;
            vdisk.ReportedOnlyPhantomsRemain = onlyPhantomsRemain;
        }
    }
}

bool ObtainKey(TEncryptionKey *key, const NKikimrProto::TKeyRecord& record) {
    TString containerPath = record.GetContainerPath();
    TString pin = record.GetPin();
    TString keyId = record.GetId();
    ui64 version = record.GetVersion();

    TFileHandle containerFile(containerPath, OpenExisting | RdOnly);
    if (!containerFile.IsOpen()) {
        Cerr << "Can't open key container file# \"" << EscapeC(containerPath) << "\", make sure the file actually exists." << Endl;
        return false;
    }
    ui64 length = containerFile.GetLength();
    if (length == 0) {
        Cerr << "Key container file# \"" << EscapeC(containerPath) << "\" size is 0, make sure the file actually contains the key!" << Endl;
        return false;
    }
    TString data = TString::Uninitialized(length);
    size_t bytesRead = containerFile.Read(data.Detach(), length);
    if (bytesRead != length) {
        Cerr << "Key container file# \"" << EscapeC(containerPath) << "\" could not be read! Expected length# " << length
            << " bytesRead# " << bytesRead << ", make sure the file stays put!" << Endl;
        return false;
    }
    THashCalculator hasher;
    if (pin.size() == 0) {
        pin = "EmptyPin";
    }

    ui8 *keyBytes = 0;
    ui32 keySize = 0;
    key->Key.MutableKeyBytes(&keyBytes, &keySize);
    Y_ABORT_UNLESS(keySize == 4 * sizeof(ui64));
    ui64 *p = (ui64*)keyBytes;

    hasher.SetKey((const ui8*)pin.data(), pin.size());
    hasher.Hash(data.Detach(), data.size());
    p[0] = hasher.GetHashResult(&p[1]);
    hasher.Clear();
    hasher.SetKey((const ui8*)pin.data(), pin.size());
    TString saltBefore = "SaltBefore";
    TString saltAfter = "SaltAfter";
    hasher.Hash(saltBefore.data(), saltBefore.size());
    hasher.Hash(data.Detach(), data.size());
    hasher.Hash(saltAfter.data(), saltAfter.size());
    p[2] = hasher.GetHashResult(&p[3]);

    key->Version = version;
    key->Id = keyId;

    SecureWipeBuffer((ui8*)data.Detach(), data.size());

    return true;
}

bool NKikimr::ObtainTenantKey(TEncryptionKey *key, const NKikimrProto::TKeyConfig& keyConfig) {
    if (keyConfig.KeysSize()) {
        // TODO(cthulhu): process muliple keys here.
        auto &record = keyConfig.GetKeys(0);
        return ObtainKey(key, record);
    } else {
        YDB_LOG_INFO_COMP(BS_NODE, "No Keys in KeyConfig! Encrypted group DsProxies will not start",
            {"marker", "NW66"});
        return false;
    }
}

bool NKikimr::ObtainPDiskKey(NPDisk::TMainKey *mainKey, const NKikimrProto::TKeyConfig& keyConfig) {
    Y_ABORT_UNLESS(mainKey);
    *mainKey = NPDisk::TMainKey{};

    ui32 keysSize = keyConfig.KeysSize();
    if (!keysSize) {
        YDB_LOG_INFO_COMP(BS_NODE, "No Keys in PDiskKeyConfig! Encrypted pdisks will not start",
            {"marker", "NW69"});
        mainKey->ErrorReason = "Empty PDiskKeyConfig";
        mainKey->Keys = { NPDisk::YdbDefaultPDiskSequence };
        mainKey->IsInitialized = true;
        return false;
    }

    TVector<TEncryptionKey> keys(keysSize);
    for (ui32 i = 0; i < keysSize; ++i) {
        auto &record = keyConfig.GetKeys(i);
        if (record.GetId() == "0" && record.GetContainerPath() == "") {
            // use default pdisk key
            keys[i].Id = "0";
            keys[i].Version = record.GetVersion();

            ui8 *keyBytes = 0;
            ui32 keySize = 0;
            keys[i].Key.MutableKeyBytes(&keyBytes, &keySize);

            ui64* p = (ui64*)keyBytes;
            p[0] = NPDisk::YdbDefaultPDiskSequence;
        } else {
            if (!ObtainKey(&keys[i], record)) {
                mainKey->Keys = {};
                mainKey->ErrorReason = "Cannot obtain key, ContainerPath# " + record.GetContainerPath();
                mainKey->IsInitialized = true;
                return false;
            }
        }
    }

    std::sort(keys.begin(), keys.end(), [&](const TEncryptionKey& l, const TEncryptionKey& r) {
        return l.Version < r.Version;
    });

    for (ui32 i = 0; i < keys.size(); ++i) {
        const ui8 *key;
        ui32 keySize;
        keys[i].Key.GetKeyBytes(&key, &keySize);
        Y_DEBUG_ABORT_UNLESS(keySize == 4 * sizeof(ui64));
        mainKey->Keys.push_back(*(ui64*)key);
    }
    mainKey->IsInitialized = true;
    return true;
}

static void CleanupRemovedNodeEntries(NKikimrBlobStorage::TStorageConfig& config) {
    if (!config.GetSelfManagementConfig().GetEnabled() || !config.HasBlobStorageConfig() || !config.GetBlobStorageConfig().HasServiceSet()) {
        return;
    }

    THashSet<ui32> nodeIds;
    for (const auto& node : config.GetAllNodes()) {
        nodeIds.insert(node.GetNodeId());
    }

    auto& bsConfig = *config.MutableBlobStorageConfig();
    auto& ss = *bsConfig.MutableServiceSet();

    EraseIf(*ss.MutableVDisks(), [&](const auto& vdisk) {
        if (vdisk.HasVDiskLocation()) {
            const auto& loc = vdisk.GetVDiskLocation();
            return !nodeIds.contains(loc.GetNodeID()) && vdisk.GetEntityStatus() == NKikimrBlobStorage::EEntityStatus::DESTROY;
        }
        return false;
    });

    THashSet<std::pair<ui32, ui32>> referencedPDisks;
    for (const auto& vdisk : ss.GetVDisks()) {
        if (vdisk.HasVDiskLocation()) {
            const auto& loc = vdisk.GetVDiskLocation();
            referencedPDisks.emplace(loc.GetNodeID(), loc.GetPDiskID());
        }
    }

    EraseIf(*ss.MutablePDisks(), [&](const auto& pdisk) {
        return !nodeIds.contains(pdisk.GetNodeID()) && !referencedPDisks.contains(std::pair(pdisk.GetNodeID(), pdisk.GetPDiskID()));
    });

    if (bsConfig.HasDefineBox()) {
        auto *hosts = bsConfig.MutableDefineBox()->MutableHost();
        EraseIf(*hosts, [&](const auto& host) {
            return host.GetEnforcedNodeId() && !nodeIds.contains(host.GetEnforcedNodeId());
        });
    }
}

// Compare declarations by value for settings whose consumers use protobuf defaults.
// Keep presence for fields such as BridgePileId and fields forbidden on nested rings.
static NKikimrConfig::TStateStorageConfig NormalizeStateStorageDeclaration(NKikimrConfig::TStateStorageConfig config) {
    config.SetSSId(config.GetSSId());
    config.SetStateStorageVersion(config.GetStateStorageVersion());
    const auto normalizeGroup = [](auto& group) {
        group.SetWriteOnly(group.GetWriteOnly());
        group.SetRingGroupActorIdOffset(group.GetRingGroupActorIdOffset());
        group.SetUseRingIndexForNodeSelection(group.GetUseRingIndexForNodeSelection());
        for (auto& ring : *group.MutableRing()) {
            ring.SetIsDisabled(ring.GetIsDisabled());
            ring.SetUseSingleNodeActorId(ring.GetUseSingleNodeActorId());
            ring.SetUseRingSpecificNodeSelection(ring.GetUseRingSpecificNodeSelection());
        }
    };
    if (config.HasRing()) {
        normalizeGroup(*config.MutableRing());
    }
    for (auto& group : *config.MutableRingGroups()) {
        normalizeGroup(group);
    }
    return config;
}

bool NKikimr::NStorage::DeriveStorageConfig(const NKikimrConfig::TAppConfig& appConfig,
        NKikimrBlobStorage::TStorageConfig *config, TString *errorReason, const NKikimrConfig::TDomainsConfig *previousDomains) {
    // copy blob storage config
    if (!appConfig.HasBlobStorageConfig()) {
        *errorReason = "original config missing mandatory BlobStorageConfig section";
        return false;
    }

    if (appConfig.HasSelfManagementConfig()) {
        const auto& smFrom = appConfig.GetSelfManagementConfig();
        auto *smTo = config->MutableSelfManagementConfig();
        if (smFrom.HasGeneration() && smTo->HasGeneration() && smFrom.GetGeneration() != smTo->GetGeneration() + 1) {
            *errorReason = TStringBuilder() << "generation mismatch for SelfManagementConfig section existing Generation# "
                << smTo->GetGeneration() << " newly provided Generation# " << smFrom.GetGeneration();
            return false;
        }
        smTo->CopyFrom(smFrom);
    } else {
        config->ClearSelfManagementConfig();
    }

    const auto& bsFrom = appConfig.GetBlobStorageConfig();
    auto *bsTo = config->MutableBlobStorageConfig();

    const auto hasStaticGroupInfo = [](const NKikimrBlobStorage::TNodeWardenServiceSet& ss) {
        return ss.PDisksSize() && ss.VDisksSize() && ss.GroupsSize();
    };
    const bool distconfManagedStaticGroupInfo = !hasStaticGroupInfo(bsFrom.GetServiceSet()) && config->GetSelfManagementConfig().GetEnabled();

    if (bsFrom.HasServiceSet()) {
        const auto& ssFrom = bsFrom.GetServiceSet();
        auto *ssTo = bsTo->MutableServiceSet();

        // update availability domains if set
        if (ssFrom.AvailabilityDomainsSize()) {
            ssTo->MutableAvailabilityDomains()->CopyFrom(ssFrom.GetAvailabilityDomains());
        }

        // replace replication broker configuration
        if (ssFrom.HasReplBrokerConfig()) {
            ssTo->MutableReplBrokerConfig()->CopyFrom(ssFrom.GetReplBrokerConfig());
        } else {
            ssTo->ClearReplBrokerConfig();
        }

        // update static group information unless distconf is enabled
        if (distconfManagedStaticGroupInfo) {
            // distconf enabled, keep it as is
        } else if (!hasStaticGroupInfo(*ssTo)) {
            ssTo->MutablePDisks()->CopyFrom(ssFrom.GetPDisks());
            ssTo->MutableVDisks()->CopyFrom(ssFrom.GetVDisks());
            ssTo->MutableGroups()->CopyFrom(ssFrom.GetGroups());
        } else {
            NProtoBuf::util::MessageDifferencer differ;

            auto error = [&](auto&& key, const char *error) {
                *errorReason = TStringBuilder() << key() << ' ' << error;
                return false;
            };

            auto pdiskKey = [](const auto *item) {
                return TStringBuilder() << "PDisk [" << item->GetNodeID() << ':' << item->GetPDiskID() << ']';
            };

            auto vdiskKey = [](const auto *item) {
                return TStringBuilder() << "VSlot [" << item->GetNodeID() << ':' << item->GetPDiskID() << ':'
                    << item->GetVDiskSlotID() << ']';
            };

            auto groupKey = [](const auto *item) {
                return TStringBuilder() << "group " << item->GetGroupID();
            };

            auto duplicateKey = [&](auto&& key) { return error(std::move(key), "duplicate key in existing StorageConfig"); };
            auto removed = [&](auto&& key) { return error(std::move(key), "was removed from BlobStorageConfig of newly provided configuration"); };
            auto mismatch = [&](auto&& key) { return error(std::move(key), "configuration item mismatch"); };

            THashMap<std::tuple<ui32, ui32>, const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk*> pdiskMap;
            for (const auto& item : ssTo->GetPDisks()) {
                if (const auto [it, inserted] = pdiskMap.emplace(std::make_tuple(item.GetNodeID(), item.GetPDiskID()),
                        &item); !inserted) {
                    return duplicateKey(std::bind(pdiskKey, &item));
                }
            }
            for (const auto& item : ssFrom.GetPDisks()) {
                if (const auto it = pdiskMap.find(std::make_tuple(item.GetNodeID(), item.GetPDiskID())); it == pdiskMap.end()) {
                    return removed(std::bind(pdiskKey, &item));
                } else if (!differ.Equals(item, *it->second)) {
                    return mismatch(std::bind(pdiskKey, &item));
                } else {
                    pdiskMap.erase(it);
                }
            }
            if (!pdiskMap.empty()) {
                TStringStream err;
                err << "some static PDisks were removed in newly provided configuration:";
                for (const auto& [id, _] : pdiskMap) {
                    const auto& [nodeId, pdiskId] = id;
                    err << " [" << nodeId << ':' << pdiskId << ']';
                }
                *errorReason = std::move(err.Str());
                return false;
            }

            THashMap<std::tuple<ui32, ui32, ui32>, const NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk*> vdiskMap;
            for (const auto& item : ssTo->GetVDisks()) {
                if (!item.HasVDiskLocation()) {
                    *errorReason = "VDisk in existing StorageConfig doesn't have VDiskLocation field set";
                    return false;
                }
                const auto& loc = item.GetVDiskLocation();
                if (const auto [it, inserted] = vdiskMap.emplace(std::make_tuple(loc.GetNodeID(), loc.GetPDiskID(),
                        loc.GetVDiskSlotID()), &item); !inserted) {
                    return duplicateKey(std::bind(vdiskKey, &loc));
                }
            }
            for (const auto& item : ssFrom.GetVDisks()) {
                if (!item.HasVDiskLocation()) {
                    *errorReason = "VDisk in newly provided configuration doesn't have VDiskLocation field set";
                    return false;
                }
                const auto& loc = item.GetVDiskLocation();
                if (const auto it = vdiskMap.find(std::make_tuple(loc.GetNodeID(), loc.GetPDiskID(),
                        loc.GetVDiskSlotID())); it == vdiskMap.end()) {
                    return removed(std::bind(vdiskKey, &loc));
                } else if (!differ.Equals(item, *it->second)) {
                    return mismatch(std::bind(vdiskKey, &loc));
                } else {
                    vdiskMap.erase(it);
                }
            }
            if (!vdiskMap.empty()) {
                TStringStream err;
                err << "some static VDisks were removed in newly provided configuration:";
                for (const auto& [id, _] : vdiskMap) {
                    const auto& [nodeId, pdiskId, vdiskSlotId] = id;
                    err << " [" << nodeId << ':' << pdiskId << ':' << vdiskSlotId << ']';
                }
                *errorReason = std::move(err.Str());
                return false;
            }

            THashMap<ui32, const NKikimrBlobStorage::TGroupInfo*> groupMap;
            for (const auto& item : ssTo->GetGroups()) {
                if (const auto [it, inserted] = groupMap.emplace(item.GetGroupID(), &item); !inserted) {
                    return duplicateKey(std::bind(groupKey, &item));
                }
            }
            for (const auto& item : ssFrom.GetGroups()) {
                if (const auto it = groupMap.find(item.GetGroupID()); it == groupMap.end()) {
                    return removed(std::bind(groupKey, &item));
                } else if (!differ.Equals(item, *it->second)) {
                    return mismatch(std::bind(groupKey, &item));
                } else {
                    groupMap.erase(it);
                }
            }
            if (!groupMap.empty()) {
                *errorReason = "some static groups were removed in newly provided configuration";
                return false;
            }
        }
    }

    // copy define box
    if (bsFrom.HasDefineBox()) {
        bsTo->MutableDefineBox()->CopyFrom(bsFrom.GetDefineBox());
    } else {
        bsTo->ClearDefineBox();
    }
    bsTo->MutableDefineHostConfig()->CopyFrom(bsFrom.GetDefineHostConfig());
    bsTo->MutableStoragePoolPileOverrides()->CopyFrom(bsFrom.GetStoragePoolPileOverrides());

    if (bsFrom.HasBscSettings()) {
        bsTo->MutableBscSettings()->CopyFrom(bsFrom.GetBscSettings());
    } else {
        bsTo->ClearBscSettings();
    }

    if (bsFrom.HasBridgeSyncRateBytesPerSecond()) {
        bsTo->SetBridgeSyncRateBytesPerSecond(bsFrom.GetBridgeSyncRateBytesPerSecond());
    } else {
        bsTo->ClearBridgeSyncRateBytesPerSecond();
    }

    // copy PDiskConfig from DefineHostConfig/DefineBox if this section is managed automatically
    if (!hasStaticGroupInfo(bsFrom.GetServiceSet()) && config->GetSelfManagementConfig().GetEnabled()) {
        THashMap<std::tuple<ui32, TString>, NKikimrBlobStorage::TPDiskConfig> pdiskConfigs;
        auto callback = [&](const auto& node, const auto& drive) {
            if (drive.HasPDiskConfig()) {
                pdiskConfigs.emplace(std::make_tuple(node.GetNodeId(), drive.GetPath()), drive.GetPDiskConfig());
            }
        };
        EnumerateConfigDrives(*config, 0, callback, nullptr, true);
        for (auto& pdisk : *bsTo->MutableServiceSet()->MutablePDisks()) {
            const auto key = std::make_tuple(pdisk.GetNodeID(), pdisk.GetPath());
            if (const auto it = pdiskConfigs.find(key); it != pdiskConfigs.end()) {
                pdisk.MutablePDiskConfig()->CopyFrom(it->second);
            } else {
                pdisk.ClearPDiskConfig();
            }
        }
    }

    // copy nameservice-related things
    if (!appConfig.HasNameserviceConfig()) {
        *errorReason = "origin config missing mandatory NameserviceConfig section";
        return false;
    }

    const auto& nsFrom = appConfig.GetNameserviceConfig();
    auto *nodes = config->MutableAllNodes();

    THashMap<TString, TBridgePileId> piles;
    if (appConfig.HasBridgeConfig()) {
        const auto& p = appConfig.GetBridgeConfig().GetPiles();
        for (int i = 0; i < p.size(); ++i) {
            if (const auto error = NStorage::ValidateBackupPileConfig(p[i].GetType(), p[i].HasBackup() ? &p[i].GetBackup() : nullptr)) {
                *errorReason = TStringBuilder() << "pile '" << p[i].GetName() << "': " << *error;
                return false;
            }
            if (!p[i].HasName()) {
                *errorReason = "missing pile name";
                return false;
            }
            const auto [it, inserted] = piles.try_emplace(p[i].GetName(), TBridgePileId::FromPileIndex(i));
            if (!inserted) {
                *errorReason = TStringBuilder() << "duplicate pile name " << p[i].GetName();
                return false;
            }
        }
        if (piles.empty()) {
            *errorReason = "pile set can't be empty when bridge mode is enabled";
            return false;
        }
    }

    // just copy AllNodes from TAppConfig into TStorageConfig
    nodes->Clear();
    for (const auto& node : nsFrom.GetNode()) {
        auto *r = nodes->Add();
        r->SetHost(node.GetInterconnectHost());
        r->SetPort(node.GetPort());
        r->SetNodeId(node.GetNodeId());
        if (node.HasLocation()) {
            r->MutableLocation()->CopyFrom(node.GetLocation());
        } else if (node.HasWalleLocation()) {
            r->MutableLocation()->CopyFrom(node.GetWalleLocation());
        }
        const auto& bridgePileName = TNodeLocation(r->GetLocation()).GetBridgePileName();
        if (!piles.empty()) {
            // pile name may be omitted only for single-pile configuration (cluster converted from non-bridged one)
            if (!bridgePileName && piles.size() != 1) {
                *errorReason = TStringBuilder() << "mandatory pile name is missing for node " << r->GetNodeId()
                    << " (nodes of the cluster converted from non-bridged one have to get the name of its pile before"
                    " other piles are added)";
                return false;
            } else if (bridgePileName && !piles.contains(*bridgePileName)) {
                *errorReason = TStringBuilder() << "unknown pile name '" << *bridgePileName << "' for node "
                    << r->GetNodeId();
                return false;
            }
        } else if (bridgePileName) {
            *errorReason = "pile name can't be specified when Bridge mode is not enabled";
            return false;
        }
    }

    if (distconfManagedStaticGroupInfo) {
        CleanupRemovedNodeEntries(*config);
    }

    // and copy ClusterUUID from there too
    config->SetClusterUUID(nsFrom.GetClusterUUID());

    if (appConfig.HasDomainsConfig()) {
        const auto& domains = appConfig.GetDomainsConfig();

        using TDomains = NKikimrConfig::TDomainsConfig;
        using TConfig = NKikimrConfig::TStateStorageConfig;
        const auto findShared = [](const TDomains& domains) -> const TConfig* {
            if (domains.DomainSize() == 1) {
                const auto& domain = domains.GetDomain(0);
                for (const auto& ss : domains.GetStateStorage()) {
                    if (!domain.SSIdSize() || (domain.SSIdSize() == 1 && ss.GetSSId() == domain.GetSSId(0))) {
                        return &ss;
                    }
                }
            }
            return nullptr;
        };
        const auto *shared = findShared(domains);
        const auto *previousShared = previousDomains ? findShared(*previousDomains) : nullptr;
        const auto update = [&](const char *name, bool hasCurrent, auto mutableConfig,
                auto hasExplicit, auto getExplicit) {
            const auto getDeclared = [&](const TDomains& source, const TConfig *fallback) {
                return (source.*hasExplicit)() ? &(source.*getExplicit)() : fallback;
            };
            const TConfig *declared = getDeclared(domains, shared);
            if (!declared) {
                return true;
            }
            if (previousDomains && hasCurrent) {
                const TConfig *previous = getDeclared(*previousDomains, previousShared);
                using NProtoBuf::util::MessageDifferencer;
                if (previous && (MessageDifferencer::Equals(*previous, *declared) ||
                        MessageDifferencer::Equals(NormalizeStateStorageDeclaration(*previous),
                            NormalizeStateStorageDeclaration(*declared)))) {
                    // SelfHeal may have replaced this layout since the operator last edited it.
                    return true;
                }
            }

            auto *current = (config->*mutableConfig)();
            *errorReason = hasCurrent ? NConfig::ValidateStateStorageConfig(name, *current, *declared)
                : NConfig::ValidateStateStorageConfigLayout(name, *declared);
            if (!errorReason->empty()) {
                return false;
            }
            current->CopyFrom(*declared);
            return true;
        };

#define UPDATE_STATE_STORAGE(NAME) \
        update(#NAME, config->Has##NAME##Config(), \
            &NKikimrBlobStorage::TStorageConfig::Mutable##NAME##Config, \
            &TDomains::HasExplicit##NAME##Config, &TDomains::GetExplicit##NAME##Config)

        if (!UPDATE_STATE_STORAGE(StateStorage) || !UPDATE_STATE_STORAGE(StateStorageBoard) ||
                !UPDATE_STATE_STORAGE(SchemeBoard)) {
            return false;
        }
#undef UPDATE_STATE_STORAGE
    }

    return true;
}

bool NKikimr::ObtainStaticKey(TEncryptionKey *key) {
    // TODO(cthulhu): Replace this with real data
    key->Key.SetKey((ui8*)"TestStaticKey", 13);
    key->Version = 1;
    key->Id = "TestStaticKeyId";
    return true;
}

IActor* NKikimr::CreateBSNodeWarden(const TIntrusivePtr<TNodeWardenConfig> &cfg) {
    return new NStorage::TNodeWarden(cfg);
}
