#include <ydb/core/testlib/tablet_helpers.h>

#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/blobstorage/base/infer_pdisk_slot_count_settings.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/nodewarden/node_warden.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_impl.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_test_peer.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/control/immediate_control_board_impl.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_impl.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_tools.h>
#include <ydb/core/blobstorage/pdisk/metadata/blobstorage_pdisk_metadata.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_data.h>
#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/library/pdisk_io/aio.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_ut_http_request.h>
#include <ydb/core/blobstorage/vdisk/localrecovery/localrecovery_public.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_pdiskctx.h>
#include <ydb/core/mind/bscontroller/bsc.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/tx/scheme_board/cache.h>
#include <ydb/core/tx/scheme_board/events_internal.h>
#include <ydb/core/tx/scheme_board/events_schemeshard.h>

#include <ydb/library/pdisk_io/sector_map.h>
#include <ydb/library/yaml_config/yaml_config_compress.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/util/random.h>

#include <google/protobuf/text_format.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/folder/tempdir.h>
#include <util/generic/scope.h>
#include <util/stream/file.h>
#if defined(__linux__)
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_test_peer.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/blobstorage/ddisk/ddisk_actor_test_peer.h>
#include <ydb/library/pdisk_io/uring_router_test_peer.h>
#include <ydb/library/pdisk_io/uring_test_support.h>
#include <sys/file.h>
#include <atomic>
#endif
#include <functional>
#include <optional>

const bool STRAND_PDISK = true;
#ifndef NDEBUG
const bool ENABLE_DETAILED_HIVE_LOG = true;
#else
const bool ENABLE_DETAILED_HIVE_LOG = false;
#endif


namespace NKikimr {

namespace NBlobStorageNodeWardenTest{

#define ENABLE_FORKED_TESTS 0
#if ENABLE_FORKED_TESTS
#    define CUSTOM_UNIT_TEST(a) SIMPLE_UNIT_FORKED_TEST(a)
#else
#define CUSTOM_UNIT_TEST(a) Y_UNIT_TEST(a)
#endif //ENABLE_FORKED_TESTS

#define VERBOSE_COUT(str) \
do { \
    if (IsVerbose) { \
        Cerr << (TStringBuilder() << str << Endl); \
    } \
} while(false)

#define LOW_VERBOSE_COUT(str) \
do { \
    if (IsLowVerbose) { \
        Cerr << (TStringBuilder() << str << Endl); \
    } \
} while(false)


static bool IsVerbose = true;

static yexception LastException;

constexpr ui32 DOMAIN_ID = 1;

using TAppPreprocessor = std::function<void(TAppPrepare&)>;
using TNodeWardenConfigPreprocessor = std::function<void(ui32, TNodeWardenConfig&)>;

using namespace NActors;

void RegisterSharedControl(THotSwap<TControl>& icbControl, TAtomicBase defaultValue,
        TAtomicBase lowerBound, TAtomicBase upperBound, TAtomicBase currentValue) {
    TControlWrapper control(defaultValue, lowerBound, upperBound);
    TControlBoard::RegisterSharedControl(control, icbControl);
    TControlBoard::SetValue(currentValue, icbControl);
}

void FormatPDiskRandomKeys(TString path, ui32 diskSize, ui32 chunkSize, ui64 guid, bool isGuidValid,
        TIntrusivePtr<NPDisk::TSectorMap> sectorMap, bool enableSmallDiskOptimization) {
    NPDisk::TKey chunkKey;
    NPDisk::TKey logKey;
    NPDisk::TKey sysLogKey;
    SafeEntropyPoolRead(&chunkKey, sizeof(NKikimr::NPDisk::TKey));
    SafeEntropyPoolRead(&logKey, sizeof(NKikimr::NPDisk::TKey));
    SafeEntropyPoolRead(&sysLogKey, sizeof(NKikimr::NPDisk::TKey));

    if (!isGuidValid) {
        SafeEntropyPoolRead(&guid, sizeof(guid));
    }

    TFormatOptions options;
    options.SectorMap = sectorMap;
    options.EnableSmallDiskOptimization = enableSmallDiskOptimization;

    NKikimr::FormatPDisk(path, diskSize, 4 << 10, chunkSize,
            guid, chunkKey, logKey,
            sysLogKey, NPDisk::YdbDefaultPDiskSequence, "Test", options);
}

void SetupLogging(TTestActorRuntime& runtime) {
    NActors::NLog::EPriority priority = ENABLE_DETAILED_HIVE_LOG ? NLog::PRI_DEBUG : NLog::PRI_ERROR;
    NActors::NLog::EPriority otherPriority = NLog::PRI_ERROR;

    runtime.SetLogPriority(NKikimrServices::BS_NODE, priority);
    runtime.SetLogPriority(NKikimrServices::BS_CONTROLLER, priority);
    runtime.SetLogPriority(NKikimrServices::BS_PDISK, otherPriority);
    runtime.SetLogPriority(NKikimrServices::TABLET_MAIN, otherPriority);
    runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, otherPriority);
    runtime.SetLogPriority(NKikimrServices::BS_PROXY, otherPriority);
    runtime.SetLogPriority(NKikimrServices::PIPE_CLIENT, otherPriority);
    runtime.SetLogPriority(NKikimrServices::TABLET_RESOLVER, otherPriority);

    runtime.SetLogPriority(NKikimrServices::BS_SKELETON, otherPriority);
    runtime.SetLogPriority(NKikimrServices::BS_SYNCJOB, otherPriority);
    runtime.SetLogPriority(NKikimrServices::BS_SYNCER, otherPriority);
}

void SetupServices(TTestActorRuntime &runtime, TString extraPath, TIntrusivePtr<NPDisk::TSectorMap> extraSectorMap,
        TAppPreprocessor appPreprocessor = {}, TNodeWardenConfigPreprocessor nodeWardenConfigPreprocessor = {},
        bool setupController = true, bool strandPDisk = STRAND_PDISK) {
    const ui32 domainsNum = 1;
    const ui32 disksInDomain = 1;

    TAppPrepare app;

    {
        TString baseDir = runtime.GetTempDir();
        TString keyfile = Sprintf("%s/key.txt", baseDir.data());

        TFileOutput file(keyfile);
        file << "some data";
        app.SetKeyForNode(keyfile, 0);
    }

    { // setup domain info
        app.ClearDomainsAndHive();
        auto domain = TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds("dc-1", 1, 0,
                                                                                  100500,
                                                                                  TVector<ui64>{},
                                                                                  TVector<ui64>{},
                                                                                  TVector<ui64>{},
                                                                                  DefaultPoolKinds(2));
        app.AddDomain(domain.Release());
        app.AddHive(MakeDefaultHiveID());
    }

    SetupChannelProfiles(app);
    if (appPreprocessor) {
        appPreprocessor(app);
    }

    if (false) { // setup channel profiles
        TIntrusivePtr<TChannelProfiles> channelProfiles = new TChannelProfiles;
        channelProfiles->Profiles.emplace_back();
        TChannelProfiles::TProfile &profile = channelProfiles->Profiles.back();
        for (ui32 channelIdx = 0; channelIdx < 3; ++channelIdx) {
            profile.Channels.push_back(
                TChannelProfiles::TProfile::TChannel(TBlobStorageGroupType::Erasure4Plus2Block, 0,
                    NKikimrBlobStorage::TVDiskKind::Default));
        }
        app.SetChannels(std::move(channelProfiles));
    }

    ui32 groupId = TGroupID(EGroupConfigurationType::Static, DOMAIN_ID, 0).GetRaw();
    for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
        SetupStateStorage(runtime, nodeIndex);

        TStringStream str;
        str << "AvailabilityDomains: " << DOMAIN_ID << Endl;
        str << "PDisks { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 Path: \"pdisk0.dat\"}" << Endl;
        str << "" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 0 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 0 }" << Endl;
        str << "}" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 1 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 1 }" << Endl;
        str << "}" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 2 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 2 }" << Endl;
        str << "}" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 3 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 3 }" << Endl;
        str << "}" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 4 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 4 }" << Endl;
        str << "}" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 5 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 5 }" << Endl;
        str << "}" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 6 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 6 }" << Endl;
        str << "}" << Endl;
        str << "VDisks {" << Endl;
        str << "    VDiskID { GroupID: " << groupId << " GroupGeneration: 1 Ring: 0 Domain: 7 VDisk: 0 }" << Endl;
        str << "    VDiskLocation { NodeID: $Node1 PDiskID: 0 PDiskGuid: 1 VDiskSlotID: 7 }" << Endl;
        str << "}" << Endl;
        str << "" << Endl;
        str << "Groups {" << Endl;
        str << "    GroupID: " << groupId << Endl;
        str << "    GroupGeneration: 1 " << Endl;
        str << "    ErasureSpecies: 4 " << Endl;// Block42
        str << "    Rings {" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 0 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 1 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 2 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 3 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 4 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 5 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 6 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "        FailDomains {" << Endl;
        str << "            VDiskLocations { NodeID: $Node1 PDiskID: 0 VDiskSlotID: 7 PDiskGuid: 1 }" << Endl;
        str << "        }" << Endl;
        str << "    }" << Endl;
        str << "}";
        TString staticConfig(str.Str());

        SubstGlobal(staticConfig, "$Node1", Sprintf("%" PRIu32, runtime.GetNodeId(0)));

        TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig(new TNodeWardenConfig());
//            nodeWardenConfig->Monitoring = monitoring;
        google::protobuf::TextFormat::ParseFromString(staticConfig, nodeWardenConfig->BlobStorageConfig->MutableServiceSet());

        if (nodeIndex == 0) {
            nodeWardenConfig->SectorMaps[extraPath] = extraSectorMap;
            ObtainTenantKey(&nodeWardenConfig->TenantKey, app.Keys[0]);
            ObtainStaticKey(&nodeWardenConfig->StaticKey);

            TString baseDir = runtime.GetTempDir();

            TIntrusivePtr<NPDisk::TSectorMap> sectorMap(new NPDisk::TSectorMap());
            sectorMap->ForceSize(64ull << 30ull);


            TString pDiskPath0 = TStringBuilder() << "SectorMap:" << baseDir << "pdisk_map";
            nodeWardenConfig->BlobStorageConfig->MutableServiceSet()->MutablePDisks(0)->SetPath(pDiskPath0);
            nodeWardenConfig->SectorMaps[pDiskPath0] = sectorMap;

            ui64 pDiskGuid = 1;
            static ui64 iteration = 0;
            ++iteration;
            TFormatOptions options;
            options.SectorMap = sectorMap;
            options.EnableSmallDiskOptimization = false;
            ::NKikimr::FormatPDisk(pDiskPath0, 0, 4 << 10, 32u << 20u, pDiskGuid,
                0x1234567890 + iteration, 0x4567890123 + iteration, 0x7890123456 + iteration,
                NPDisk::YdbDefaultPDiskSequence, "", options);


            // Magic path from testlib, do not change it
            TString pDiskPath1 = TStringBuilder() << baseDir << "pdisk_1.dat";
            TIntrusivePtr<NPDisk::TSectorMap> sectorMap1(new NPDisk::TSectorMap());
            sectorMap1->ForceSize(64ull << 30ull);
            sectorMap1->ZeroInit(32);
            nodeWardenConfig->SectorMaps[pDiskPath1] = sectorMap1;
        }

        if (nodeWardenConfigPreprocessor) {
            nodeWardenConfigPreprocessor(nodeIndex, *nodeWardenConfig);
        }

        SetupBSNodeWarden(runtime, nodeIndex, nodeWardenConfig.Release());
        SetupTabletResolver(runtime, nodeIndex);
    }

    SetupPDiskSubsystem(&runtime, strandPDisk);
    runtime.Initialize(app.Unwrap());

    for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
        TActorId localActor = runtime.GetLocalServiceId(
            MakeBlobStorageNodeWardenID(runtime.GetNodeId(nodeIndex)), nodeIndex);
        runtime.EnableScheduleForActor(localActor, true);
    }

    if (!runtime.IsRealThreads()) {
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(
            TEvBlobStorage::EvLocalRecoveryDone, domainsNum * disksInDomain));
        runtime.DispatchEvents(options);
    }

    if (setupController) {
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeBSControllerID(),
            TTabletTypes::BSController, TBlobStorageGroupType::ErasureMirror3dc, groupId),
            &CreateFlatBsController);

        SetupBoxAndStoragePool(runtime, runtime.AllocateEdgeActor());
    }
}

void Setup(TTestActorRuntime &runtime, TString extraPath, TIntrusivePtr<NPDisk::TSectorMap> extraSectorMap,
        TAppPreprocessor appPreprocessor = {}, TNodeWardenConfigPreprocessor nodeWardenConfigPreprocessor = {},
        bool setupController = true, bool strandPDisk = STRAND_PDISK) {
    SetupLogging(runtime);
    SetupServices(runtime, extraPath, extraSectorMap,
        std::move(appPreprocessor), std::move(nodeWardenConfigPreprocessor), setupController, strandPDisk);
//    runtime.SetLogPriority(NKikimrServices::BS_CONTROLLER, NLog::PRI_DEBUG);
//    runtime.SetLogPriority(NKikimrServices::BS_NODE, NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::BS_PROXY, NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::BS_PROXY_PUT, NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::BS_PROXY_BLOCK, NLog::PRI_DEBUG);
//    runtime.SetLogPriority(NKikimrServices::BS_PDISK, NLog::PRI_DEBUG);
//    runtime.SetLogPriority(NKikimrServices::BS_QUEUE, NLog::PRI_DEBUG);
}

Y_UNIT_TEST_SUITE(TBlobStorageWardenTest) {
    ui64 GetBsc(TTestActorRuntime& /*runtime*/) {
        return MakeBSControllerID();
    }

    void AssertReplQuoterRate(const TReplQuoter::TPtr& quoter, ui64 expectedBytesPerSecond) {
        UNIT_ASSERT(quoter);
        const ui64 expectedMaxPacketSize = expectedBytesPerSecond
            * TReplQuoter::GetCapacity().MicroSeconds()
            / TDuration::Seconds(1).MicroSeconds();
        UNIT_ASSERT_VALUES_EQUAL(quoter->GetMaxPacketSize(), expectedMaxPacketSize);
    }

    CUSTOM_UNIT_TEST(ApplyReplBrokerConfigUpdatesAllQuoters) {
        auto nodeWardenConfig = MakeIntrusive<TNodeWardenConfig>();
        NStorage::TNodeWarden warden(nodeWardenConfig);
        NStorage::TNodeWardenTestPeer::InitializeReplQuoters(warden, 10);
        NStorage::TNodeWardenTestPeer::AddReplPDisk(warden, 1, NPDisk::DEVICE_TYPE_ROT, 10);
        NStorage::TNodeWardenTestPeer::AddReplPDisk(warden, 2, NPDisk::DEVICE_TYPE_SSD, 10);
        NStorage::TNodeWardenTestPeer::AddReplPDisk(warden, 3, NPDisk::DEVICE_TYPE_NVME, 10);

        NKikimrBlobStorage::TNodeWardenServiceSet::TReplBrokerConfig config;
        config.SetTotalRequestBytesPerSecond(1'100);
        config.SetTotalResponseBytesPerSecond(1'200);

        const auto addMediaQuota = [&](NKikimrBlobStorage::EPDiskType type, ui64 read, ui64 write) {
            auto *quota = config.AddMediaTypeQuota();
            quota->SetType(type);
            quota->SetReadBytesPerSecond(read);
            quota->SetWriteBytesPerSecond(write);
        };
        addMediaQuota(NKikimrBlobStorage::EPDiskType::ROT, 2'100, 2'200);
        addMediaQuota(NKikimrBlobStorage::EPDiskType::SSD, 3'100, 3'200);
        addMediaQuota(NKikimrBlobStorage::EPDiskType::NVME, 4'100, 4'200);

        NStorage::TNodeWardenTestPeer::ApplyReplBrokerConfig(warden, config);

        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplNodeRequestQuoter(warden), 1'100);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplNodeResponseQuoter(warden), 1'200);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskReadQuoter(warden, 1), 2'100);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskWriteQuoter(warden, 1), 2'200);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskReadQuoter(warden, 2), 3'100);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskWriteQuoter(warden, 2), 3'200);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskReadQuoter(warden, 3), 4'100);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskWriteQuoter(warden, 3), 4'200);
    }

    CUSTOM_UNIT_TEST(ApplyReplBrokerConfigDecreasesRatesAndRestoresDefaults) {
        auto nodeWardenConfig = MakeIntrusive<TNodeWardenConfig>();
        NStorage::TNodeWarden warden(nodeWardenConfig);
        NStorage::TNodeWardenTestPeer::InitializeReplQuoters(warden, 10);
        NStorage::TNodeWardenTestPeer::AddReplPDisk(warden, 1, NPDisk::DEVICE_TYPE_ROT, 10);
        NStorage::TNodeWardenTestPeer::AddReplPDisk(warden, 2, NPDisk::DEVICE_TYPE_SSD, 10);
        NStorage::TNodeWardenTestPeer::AddReplPDisk(warden, 3, NPDisk::DEVICE_TYPE_NVME, 10);

        NKikimrBlobStorage::TNodeWardenServiceSet::TReplBrokerConfig highConfig;
        highConfig.SetTotalRequestBytesPerSecond(900'000'000);
        highConfig.SetTotalResponseBytesPerSecond(800'000'000);
        auto *highQuota = highConfig.AddMediaTypeQuota();
        highQuota->SetType(NKikimrBlobStorage::EPDiskType::ROT);
        highQuota->SetReadBytesPerSecond(700'000'000);
        highQuota->SetWriteBytesPerSecond(600'000'000);
        NStorage::TNodeWardenTestPeer::ApplyReplBrokerConfig(warden, highConfig);

        NKikimrBlobStorage::TNodeWardenServiceSet::TReplBrokerConfig lowConfig;
        lowConfig.SetTotalRequestBytesPerSecond(90'000'000);
        lowConfig.SetTotalResponseBytesPerSecond(80'000'000);
        auto *lowQuota = lowConfig.AddMediaTypeQuota();
        lowQuota->SetType(NKikimrBlobStorage::EPDiskType::ROT);
        lowQuota->SetReadBytesPerSecond(70'000'000);
        lowQuota->SetWriteBytesPerSecond(60'000'000);
        NStorage::TNodeWardenTestPeer::ApplyReplBrokerConfig(warden, lowConfig);

        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplNodeRequestQuoter(warden), 90'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplNodeResponseQuoter(warden), 80'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskReadQuoter(warden, 1), 70'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskWriteQuoter(warden, 1), 60'000'000);

        NKikimrBlobStorage::TNodeWardenServiceSet::TReplBrokerConfig defaultConfig;
        NStorage::TNodeWardenTestPeer::ApplyReplBrokerConfig(warden, defaultConfig);

        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplNodeRequestQuoter(warden), 500'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplNodeResponseQuoter(warden), 500'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskReadQuoter(warden, 1), 100'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskWriteQuoter(warden, 1), 100'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskReadQuoter(warden, 2), 200'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskWriteQuoter(warden, 2), 200'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskReadQuoter(warden, 3), 300'000'000);
        AssertReplQuoterRate(NStorage::TNodeWardenTestPeer::GetReplPDiskWriteQuoter(warden, 3), 300'000'000);
    }

    ui32 CreatePDisk(TTestActorRuntime &runtime, ui32 nodeIdx, TString path, ui64 guid, ui32 pdiskId, ui64 pDiskCategory,
            const NKikimrBlobStorage::TPDiskConfig* pdiskConfig = nullptr, TActorId nodeWarden = {}) {
        VERBOSE_COUT(" Creating pdisk");

        ui32 nodeId = runtime.GetNodeId(nodeIdx);
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, nodeId);
        auto& record = ev->Record;
        auto *pdisk = record.MutableServiceSet()->AddPDisks();
        pdisk->SetNodeID(nodeId);
        pdisk->SetPDiskID(pdiskId);
        pdisk->SetPath(path);
        pdisk->SetPDiskGuid(guid);
        pdisk->SetPDiskCategory(pDiskCategory);
        pdisk->SetEntityStatus(NKikimrBlobStorage::CREATE);
        if (pdiskConfig) {
            pdisk->MutablePDiskConfig()->CopyFrom(*pdiskConfig);
        }

        if (!nodeWarden) {
            nodeWarden = MakeBlobStorageNodeWardenID(nodeId);
        }
        runtime.Send(IEventHandle::New(nodeWarden, TActorId(), ev.release()));

        return pdiskId;
    }

    void DestroyAllPDisks(TTestActorRuntime &runtime, ui32 nodeIdx, TActorId nodeWarden = {}) {
        VERBOSE_COUT(" Destroying all pdisks");

        ui32 nodeId = runtime.GetNodeId(nodeIdx);
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, nodeId);
        auto& record = ev->Record;
        record.SetComprehensive(true);
        record.MutableServiceSet()->ClearPDisks();

        if (!nodeWarden) {
            nodeWarden = MakeBlobStorageNodeWardenID(nodeId);
        }
        runtime.Send(IEventHandle::New(nodeWarden, TActorId(), ev.release()));
    }

    void Put(TTestActorRuntime &runtime, TActorId &sender, ui32 groupId, TLogoBlobID logoBlobId, TString data, NKikimrProto::EReplyStatus expectAnsver = NKikimrProto::OK) {
        VERBOSE_COUT(" Sending TEvPut");
        TActorId proxy = MakeBlobStorageProxyID(groupId);
        ui32 nodeId = sender.NodeId();
        TActorId nodeWarden = MakeBlobStorageNodeWardenID(nodeId);
        ui64 cookie = 6543210;
        runtime.Send(IEventHandle::New(proxy, sender,
            NActors::NewEvent<TEvBlobStorage::TEvPut>(logoBlobId, data, TInstant::Max()),
            IEventHandle::FlagForwardOnNondelivery, cookie, &nodeWarden), sender.NodeId() - runtime.GetNodeId(0));

        TAutoPtr<IEventHandle> handle;
        auto putResult = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvPutResult>(handle);
        UNIT_ASSERT(putResult);
        UNIT_ASSERT_C(putResult->Status == expectAnsver,
                "Status# " << NKikimrProto::EReplyStatus_Name(putResult->Status));
        UNIT_ASSERT_EQUAL(handle->Cookie, cookie);
    }

    CUSTOM_UNIT_TEST(PhysicalChunkSizeRealVDiskRecovery) {
        const ui32 groupId = TGroupID(EGroupConfigurationType::Static, DOMAIN_ID, 0).GetRaw();
        NPDisk::TDiskFormat format;
        format.Clear(true);
        format.SectorSize = 4096;
        format.ChunkSize = 128_MB;
        // Exercise both the small-blob log/Hull path and huge-heap chunk allocation.
        const TVector<TString> payloads = {TString(1024, 's'), TString(4_MB, 'h')};
        TIntrusivePtr<NPDisk::TSectorMap> diskContents;
        for (ui32 boot = 0; boot < 2; ++boot) {
            // Preserve only on-device data: the PDisk, all eight VDisks and their queues restart.
            // Recreate the same node identity on both boots.
            TTestActorRuntime::ResetFirstNodeId();
            TTestBasicRuntime runtime(1, false);
            const ui32 nodeId = runtime.GetNodeId(0);
            ui32 recoveries = 0;
            runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvLocalRecoveryDone) {
                    const auto* result = ev->Get<TEvBlobStorage::TEvLocalRecoveryDone>();
                    UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
                    if (result->PDiskCtx->PDiskId == MakeBlobStoragePDiskID(nodeId, 0)) {
                        UNIT_ASSERT_VALUES_EQUAL(result->PDiskCtx->Dsk->ChunkSize, format.GetUserAccessibleChunkSize());
                        UNIT_ASSERT_VALUES_EQUAL(result->PDiskCtx->Dsk->ChunkSize % result->PDiskCtx->Dsk->AppendBlockSize, 0);
                        ++recoveries;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
            Setup(runtime, "", nullptr, {}, [&](ui32 nodeIndex, TNodeWardenConfig& config) {
                UNIT_ASSERT_VALUES_EQUAL(nodeIndex, 0);
                const auto& pdisk = config.BlobStorageConfig->GetServiceSet().GetPDisks(0);
                auto& sectorMap = config.SectorMaps.at(pdisk.GetPath());
                if (diskContents) {
                    sectorMap = diskContents;
                } else {
                    diskContents = sectorMap;
                    TFormatOptions options;
                    options.SectorMap = sectorMap;
                    options.EnableSmallDiskOptimization = false;
                    options.PhysicalChunkSizeBytes = 128_MB;
                    FormatPDisk(pdisk.GetPath(), 0, 4096, 128_MB, pdisk.GetPDiskGuid(),
                        1, 2, 3, NPDisk::YdbDefaultPDiskSequence, "physical chunk VDisk recovery", options);
                }
            }, false /* setupController: only the static group is needed */);
            UNIT_ASSERT_VALUES_EQUAL(recoveries, 8);

            auto sender = runtime.AllocateEdgeActor();
            const auto nodeWarden = MakeBlobStorageNodeWardenID(nodeId);
            for (ui32 i = 0; i < payloads.size(); ++i) {
                const TLogoBlobID id(1234, 1, 1, 0, payloads[i].size(), i);
                if (boot == 0) {
                    Put(runtime, sender, groupId, id, payloads[i]);
                }
                runtime.Send(IEventHandle::New(MakeBlobStorageProxyID(groupId), sender,
                    NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                        NKikimrBlobStorage::EGetHandleClass::FastRead),
                    IEventHandle::FlagForwardOnNondelivery, 0, &nodeWarden));
                auto response = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvGetResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->ResponseSz, 1);
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Status, NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Buffer.ConvertToString(), payloads[i]);
            }
            if (boot == 1) {
                Put(runtime, sender, groupId, TLogoBlobID(1234, 1, 2, 0, payloads[1].size(), 0), payloads[1]);
            }
        }
    }

    CUSTOM_UNIT_TEST(VDiskChunkReadErrorKeepsNodeAlive) {
        // TPDisk::Stop answers the chunk reads that are still in its queue with ERROR. Here the PDisk's answer to
        // a VDisk chunk read is replaced with such an ERROR. The VDisk must switch to the PDisk error state instead
        // of aborting the whole process.
        const ui32 groupId = TGroupID(EGroupConfigurationType::Static, DOMAIN_ID, 0).GetRaw();
        TTestBasicRuntime runtime(1, false);
        const ui32 nodeId = runtime.GetNodeId(0);
        bool inject = false;
        ui32 readErrors = 0;
        ui32 vdiskErrors = 0;
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case NPDisk::TEvChunkReadResult::EventType:
                    if (std::exchange(inject, false)) {
                        auto *msg = ev->Get<NPDisk::TEvChunkReadResult>();
                        msg->Status = NKikimrProto::ERROR;
                        msg->ErrorReason = "PDisk is stopped";
                        ++readErrors;
                    }
                    break;
                case TEvStatusUpdate::EventType:
                    if (ev->Get<TEvStatusUpdate>()->Status == NKikimrBlobStorage::EVDiskStatus::ERROR) {
                        ++vdiskErrors;
                    }
                    break;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Setup(runtime, "", nullptr, {}, {}, false /* setupController: only the static group is needed */);

        auto sender = runtime.AllocateEdgeActor();
        // Huge parts go straight to chunks, so the get below needs chunk reads.
        const TString data(4_MB, 'h');
        const TLogoBlobID id(1234, 1, 1, 0, data.size(), 0);
        Put(runtime, sender, groupId, id, data);

        inject = true;
        const auto nodeWarden = MakeBlobStorageNodeWardenID(nodeId);
        runtime.Send(IEventHandle::New(MakeBlobStorageProxyID(groupId), sender,
            NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead),
            IEventHandle::FlagForwardOnNondelivery, 0, &nodeWarden));
        TDispatchOptions waitForError;
        waitForError.CustomFinalCondition = [&] { return vdiskErrors > 0; };
        runtime.DispatchEvents(waitForError, TDuration::Seconds(10));
        UNIT_ASSERT_C(readErrors > 0, "no chunk read was answered");
        UNIT_ASSERT_C(vdiskErrors > 0, "no VDisk switched to the error state");
    }

    void CreateStoragePool(TTestBasicRuntime& runtime, TString name, TString kind) {
        NKikimrBlobStorage::TDefineStoragePool storagePool = runtime.GetAppData().DomainsInfo->GetDomain()->StoragePoolTypes.at(kind);

        TActorId edge = runtime.AllocateEdgeActor();
        auto request = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        Y_ABORT_UNLESS(storagePool.GetKind() == kind);
        storagePool.ClearStoragePoolId();
        storagePool.SetName(name);
        storagePool.SetNumGroups(1);
        storagePool.SetEncryptionMode(1);
        request->Record.MutableRequest()->AddCommand()->MutableDefineStoragePool()->CopyFrom(storagePool);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.SendToPipe(MakeBSControllerID(), edge, request.release(), 0, pipeConfig);

        auto reply = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetResponse().GetSuccess(), true);
    }

    ui32 GetGroupFromPool(TTestBasicRuntime& runtime, TString poolName) {
        TActorId edge = runtime.AllocateEdgeActor();
        auto selectGroups = std::make_unique<TEvBlobStorage::TEvControllerSelectGroups>();
        auto *record = &selectGroups->Record;
        record->SetReturnAllMatchingGroups(true);
        auto* groupParams = record->AddGroupParameters();
        groupParams->MutableStoragePoolSpecifier()->SetName(poolName);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.SendToPipe(MakeBSControllerID(), edge, selectGroups.release(), 0, pipeConfig);

        auto reply = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerSelectGroupsResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
        return reply->Get()->Record.GetMatchingGroups(0).GetGroups(0).GetGroupID();
    }

    void SendToBsProxy(TTestBasicRuntime& runtime, TActorId sender, ui32 groupId, IEventBase *ev, ui64 cookie = 0) {
        auto flags = NActors::IEventHandle::FlagTrackDelivery
                    | NActors::IEventHandle::FlagForwardOnNondelivery;

        TActorId recipient = MakeBlobStorageProxyID(groupId);
        TActorId nodeWarden = MakeBlobStorageNodeWardenID(sender.NodeId());
        return runtime.Send(IEventHandle::New(recipient, sender, ev,
            flags, cookie, &nodeWarden, {}), sender.NodeId() - runtime.GetNodeId(0));
    }

    NKikimrBlobStorage::TDefineStoragePool DescribeStoragePool(TTestBasicRuntime& runtime, const TString& name) {
        TActorId edge = runtime.AllocateEdgeActor();
        auto selectGroups = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        auto* request = selectGroups->Record.MutableRequest();
        auto* readPool = request->AddCommand()->MutableReadStoragePool();
        readPool->SetBoxId(1);
        readPool->AddName(name);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.SendToPipe(MakeBSControllerID(), edge, selectGroups.release(), 0, pipeConfig);

        auto reply = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetResponse().GetSuccess(), true);
        return reply->Get()->Record.GetResponse().GetStatus(0).GetStoragePool(0);
    }

    void RemoveStoragePool(TTestBasicRuntime& runtime, const NKikimrBlobStorage::TDefineStoragePool& storagePool) {
        TActorId edge = runtime.AllocateEdgeActor();
        auto selectGroups = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        auto* request = selectGroups->Record.MutableRequest();
        auto* deletePool = request->AddCommand()->MutableDeleteStoragePool();
        deletePool->SetBoxId(1);
        deletePool->SetStoragePoolId(storagePool.GetStoragePoolId());
        deletePool->SetItemConfigGeneration(storagePool.GetItemConfigGeneration());

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.SendToPipe(MakeBSControllerID(), edge, selectGroups.release(), 0, pipeConfig);

        auto reply = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetResponse().GetSuccess(), true);
    }

    struct TBlockUpdates {
        TTestBasicRuntime* Runtime;
        TTestActorRuntime::TEventObserver PrevObserver = nullptr;



        TBlockUpdates(TTestBasicRuntime& runtime)
        : Runtime(&runtime)
        {
            TTestActorRuntime::TEventObserver observer = [=] (TAutoPtr<IEventHandle>& event) -> TTestActorRuntime::EEventAction {
                if (event->GetTypeRewrite() == TEvBlobStorage::EvControllerNodeServiceSetUpdate) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };
            PrevObserver = Runtime->SetObserverFunc(observer);
        }

        ~TBlockUpdates() {
            Runtime->SetObserverFunc(PrevObserver);
        }
    };

    CUSTOM_UNIT_TEST(TestSyncLogLimitControlsPassedToVDiskConfig) {
        TTestBasicRuntime runtime(1, false);

        constexpr ui64 expectedSyncLogMaxDiskAmount = 96_MB;
        constexpr ui64 expectedSyncLogMaxMemAmount = 7_MB;

        ui32 observedConfigs = 0;
        TVector<TString> mismatches;

        auto appPreprocessor = [&](TAppPrepare& app) {
            app.InitIcb(runtime.GetNodeCount());
            for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
                RegisterSharedControl(app.Icb[nodeIndex]->VDiskControls.SyncLogMaxDiskAmount,
                    0, 0, 1ull << 40, expectedSyncLogMaxDiskAmount);
                RegisterSharedControl(app.Icb[nodeIndex]->VDiskControls.SyncLogMaxMemAmount,
                    64ull << 20, 0, 1ull << 30, expectedSyncLogMaxMemAmount);
            }
        };

        auto nodeWardenConfigPreprocessor = [&](ui32, TNodeWardenConfig& config) {
            config.VDiskConfigPreprocessor = [&](TVDiskConfig& vdiskConfig) {
                ++observedConfigs;
                if (vdiskConfig.SyncLogMaxDiskAmount != expectedSyncLogMaxDiskAmount ||
                        vdiskConfig.SyncLogMaxMemAmount != expectedSyncLogMaxMemAmount) {
                    mismatches.push_back(TStringBuilder()
                        << "{SyncLogMaxDiskAmount# " << vdiskConfig.SyncLogMaxDiskAmount
                        << " SyncLogMaxMemAmount# " << vdiskConfig.SyncLogMaxMemAmount
                        << "}");
                }
            };
        };

        Setup(runtime, "", nullptr, std::move(appPreprocessor), std::move(nodeWardenConfigPreprocessor));

        UNIT_ASSERT_C(observedConfigs,
            "VDiskConfigPreprocessor was not called; NodeWarden did not create local VDisk configs");
        UNIT_ASSERT_C(mismatches.empty(),
            "NodeWarden did not pass SyncLog immediate controls to TVDiskConfig"
            << " expectedSyncLogMaxDiskAmount# " << expectedSyncLogMaxDiskAmount
            << " expectedSyncLogMaxMemAmount# " << expectedSyncLogMaxMemAmount
            << " mismatches# " << FormatList(mismatches));
    }

    // Heap-mode gauges {SizeClass, Stripe} of each running VDisk of the static group, keyed by order number.
    THashMap<ui32, std::pair<i64, i64>> StaticGroupHeapModes(TTestBasicRuntime& runtime) {
        const ui32 groupId = TGroupID(EGroupConfigurationType::Static, DOMAIN_ID, 0).GetRaw();
        THashMap<ui32, std::pair<i64, i64>> modes;
        for (ui32 orderNumber = 0; orderNumber < 8; ++orderNumber) {
            auto counters = GetServiceCounters(runtime.GetDynamicCounters(0), "vdisks");
            const std::pair<TString, TString> chain[] = {
                {"storagePool", "static"},
                {"group", Sprintf("%09" PRIu32, groupId)},
                {"orderNumber", Sprintf("%02" PRIu32, orderNumber)},
                {"pdisk", Sprintf("%09" PRIu32, 0)},
            };
            for (const auto& [name, value] : chain) {
                if (counters) {
                    counters = counters->FindSubgroup(name, value);
                }
            }
            if (!counters) {
                continue; // the VDisk is not running
            }
            counters->EnumerateSubgroups([&](const TString& name, const TString& media) {
                const auto state = counters->FindSubgroup(name, media)->FindSubgroup("subsystem", "state");
                UNIT_ASSERT(state);
                modes[orderNumber] = {state->GetCounter("HeapAllocatorSizeClass")->Val(),
                    state->GetCounter("HeapAllocatorStripe")->Val()};
            });
        }
        return modes;
    }

    // Block-4-2 static group: eight VDisks, order number equals the domain index.
    // N = 1 enables only order 0. Poisoning that disk drops both gauges.
    CUSTOM_UNIT_TEST(StaticGroupHeapAllocatorNumLeadingDisks) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, "", nullptr, {}, [&](ui32, TNodeWardenConfig& config) {
            config.FeatureFlags->SetEnableVDiskHeapAllocator(true);
            config.BlobStorageConfig->SetVDiskHeapAllocatorNumLeadingDisks(1);
        }, false);

        const auto modes = StaticGroupHeapModes(runtime);
        UNIT_ASSERT_VALUES_EQUAL(modes.size(), 8);
        for (const auto& [orderNumber, mode] : modes) {
            const bool stripe = orderNumber == 0;
            UNIT_ASSERT_VALUES_EQUAL_C(mode.first, stripe ? 0 : 1, orderNumber);
            UNIT_ASSERT_VALUES_EQUAL_C(mode.second, stripe ? 1 : 0, orderNumber);
        }

        runtime.Send(IEventHandle::New(MakeBlobStorageVDiskID(runtime.GetNodeId(0), 0, 0), {}, new TEvents::TEvPoisonPill()), 0);
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvents::TSystem::Gone));
        runtime.DispatchEvents(options);

        const auto after = StaticGroupHeapModes(runtime);
        UNIT_ASSERT_C(!after.contains(0), "order 0 gauges survived VDisk termination");
        UNIT_ASSERT_VALUES_EQUAL(after.size(), 7);
        for (const auto& [orderNumber, mode] : after) {
            UNIT_ASSERT_VALUES_EQUAL_C(mode.first, 1, orderNumber);
            UNIT_ASSERT_VALUES_EQUAL_C(mode.second, 0, orderNumber);
        }
    }

    void BlockGroup(TTestBasicRuntime& runtime, TActorId sender, ui64 tabletId, ui32 groupId, ui32 generation, bool isMonitored,
            NKikimrProto::EReplyStatus expectAnsver = NKikimrProto::EReplyStatus::OK) {
        auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(tabletId, generation, TInstant::Max());
        request->IsMonitored = isMonitored;
        SendToBsProxy(runtime, sender, groupId, request.release());
        auto reply = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvBlockResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, expectAnsver);
    }

    void CollectGroup(TTestBasicRuntime& runtime, TActorId sender, ui64 tabletId, ui32 groupId, bool isMonitored,
            NKikimrProto::EReplyStatus expectAnsver = NKikimrProto::EReplyStatus::OK) {
        auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(tabletId, Max<ui32>(), Max<ui32>(), ui32(0),
                                                                     true, Max<ui32>(), Max<ui32>(),
                                                                     nullptr, nullptr, TInstant::Max(),
                                                                     true, TWriteSource::Unknown, true);
        request->IsMonitored = isMonitored;
        SendToBsProxy(runtime, sender, groupId, request.release());
        auto reply = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvCollectGarbageResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, expectAnsver);
    }

    CUSTOM_UNIT_TEST(TestDeleteStoragePool) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, "", nullptr);

        auto sender0 = runtime.AllocateEdgeActor(0);

        CreateStoragePool(runtime, "test_storage", "pool-kind-1");
        ui32 groupId = GetGroupFromPool(runtime, "test_storage");

        ui64 tabletId = 1234;
        ui32 generation = 1;
        BlockGroup(runtime, sender0, tabletId, groupId, generation, true);
        BlockGroup(runtime, sender0, tabletId, groupId, generation, true, NKikimrProto::EReplyStatus::ALREADY);
        BlockGroup(runtime, sender0, tabletId, groupId, generation-1, true, NKikimrProto::EReplyStatus::ALREADY);

        auto describePool = DescribeStoragePool(runtime, "test_storage");
        {
            TBlockUpdates bloker(runtime);
            RemoveStoragePool(runtime, describePool);

            ++generation;
            BlockGroup(runtime, sender0, tabletId, groupId, generation++, true);
        }

        ++generation;
        BlockGroup(runtime, sender0, tabletId, groupId, generation++, true);

        RebootTablet(runtime, MakeBSControllerID(), sender0, sender0.NodeId() - runtime.GetNodeId(0));

        ++generation;
        BlockGroup(runtime, sender0, tabletId, groupId, generation++, true, NKikimrProto::EReplyStatus::NO_GROUP);
    }

    CUSTOM_UNIT_TEST(TestFilterBadSerials) {
        TTestActorSystem runtime(1);
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
        };
        runtime.Start();

        TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig(new TNodeWardenConfig());

        IActor* ac = CreateBSNodeWarden(nodeWardenConfig.Release());

        TActorId nodeWarden = runtime.Register(ac, 1);

        runtime.WrapInActorContext(nodeWarden, [](IActor* wardenActor) {
            auto vectorsEqual = [](const TVector<TString>& vec1, const TVector<TString>& vec2) {
                TVector<TString> sortedVec1 = vec1;
                TVector<TString> sortedVec2 = vec2;

                std::sort(sortedVec1.begin(), sortedVec1.end());
                std::sort(sortedVec2.begin(), sortedVec2.end());

                return sortedVec1 == sortedVec2;
            };

            auto checkHasOnlyGoodDrive = [](TVector<NPDisk::TDriveData>& drives) {
                UNIT_ASSERT_EQUAL(1, drives.size());
                UNIT_ASSERT_EQUAL(drives[0].Path, "/good1");
            };

            NStorage::TNodeWarden& warden = *dynamic_cast<NStorage::TNodeWarden*>(wardenActor);

            NPDisk::TDriveData goodDrive1;
            goodDrive1.Path = "/good1";
            goodDrive1.SerialNumber = "FOOBAR";

            NPDisk::TDriveData goodDrive2;
            goodDrive2.Path = "/good2";
            goodDrive2.SerialNumber = "BARFOO";

            NPDisk::TDriveData badDrive1;
            badDrive1.Path = "/bad1";
            char s[] = {50, 51, 52, -128, 0}; // Non-ASCII character -128.
            badDrive1.SerialNumber = TString(s);

            NPDisk::TDriveData badDrive2;
            badDrive2.Path = "/bad2";
            badDrive2.SerialNumber = "NOT\tGOOD"; // Non-printable character \t.

            NPDisk::TDriveData badDrive3;
            badDrive3.Path = "/bad3";
            badDrive3.SerialNumber = TString(101, 'F'); // Size exceeds 100.

            NPDisk::TDriveData badDrive4;
            badDrive4.Path = "/bad4";
            badDrive4.SerialNumber = "NOTGOODEITHER";
            badDrive4.SerialNumber[5] = '\0'; // Unexpected null-terminator.

            TStringStream details;

            // Check for zero drives.
            {
                TVector<NPDisk::TDriveData> drives;
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                UNIT_ASSERT_EQUAL(0, drives.size());
                UNIT_ASSERT_EQUAL(0, warden.DrivePathCounterKeys().size());
            }

            // If a drive is not present in a subsequent call, then it is removed from a counters map.
            // We check both serial number validator and also that counters are removed for missing drives.
            {
                TVector<NPDisk::TDriveData> drives = {goodDrive1, badDrive1};
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                checkHasOnlyGoodDrive(drives);
                UNIT_ASSERT(vectorsEqual(warden.DrivePathCounterKeys(), {"/good1", "/bad1"}));
            }
            {
                TVector<NPDisk::TDriveData> drives = {goodDrive1, badDrive2};
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                checkHasOnlyGoodDrive(drives);
                UNIT_ASSERT(vectorsEqual(warden.DrivePathCounterKeys(), {"/good1", "/bad2"}));
            }
            {
                TVector<NPDisk::TDriveData> drives = {goodDrive1, badDrive3};
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                checkHasOnlyGoodDrive(drives);
                UNIT_ASSERT(vectorsEqual(warden.DrivePathCounterKeys(), {"/good1", "/bad3"}));
            }
            {
                TVector<NPDisk::TDriveData> drives = {goodDrive1, badDrive4};
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                checkHasOnlyGoodDrive(drives);
                UNIT_ASSERT(vectorsEqual(warden.DrivePathCounterKeys(), {"/good1", "/bad4"}));
            }
            {
                TVector<NPDisk::TDriveData> drives = {goodDrive1, goodDrive2, badDrive4};
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                UNIT_ASSERT_EQUAL(2, drives.size());
                UNIT_ASSERT(vectorsEqual(warden.DrivePathCounterKeys(), {"/good1", "/good2", "/bad4"}));
            }
            // Check that good drives can also be removed from counters map.
            {
                TVector<NPDisk::TDriveData> drives = {goodDrive1, badDrive4};
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                checkHasOnlyGoodDrive(drives);
                UNIT_ASSERT(vectorsEqual(warden.DrivePathCounterKeys(), {"/good1", "/bad4"}));
            }
            // Check that everything is removed if there are no drives.
            {
                TVector<NPDisk::TDriveData> drives;
                warden.RemoveDrivesWithBadSerialsAndReport(drives, details);

                UNIT_ASSERT_EQUAL(0, drives.size());
                UNIT_ASSERT_EQUAL(0, warden.DrivePathCounterKeys().size());
            }
        });
    }

    CUSTOM_UNIT_TEST(SectorMapSerialIsRestoredOnlyOnCreation) {
        TTestActorSystem runtime(1);
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
        };
        runtime.Start();
        const TActorId wardenId = runtime.Register(CreateBSNodeWarden(MakeIntrusive<TNodeWardenConfig>()), 1);
        UNIT_ASSERT(runtime.WrapInActorContext(wardenId, [](IActor* actor) {
            NStorage::TNodeWarden& warden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk pdisk;
            pdisk.SetNodeID(1);
            pdisk.SetPDiskID(1);
            pdisk.SetPDiskGuid(12345);
            pdisk.SetPath("SectorMap:serial-test");

            auto* const drive = NStorage::TNodeWardenTestPeer::AddMockDevice(warden);
            drive->SetPath(pdisk.GetPath());
            drive->SetSerialNumber("original");
            const TIntrusivePtr<TPDiskConfig> initial = warden.CreatePDiskConfig(pdisk);
            UNIT_ASSERT(initial->SectorMap);
            UNIT_ASSERT_VALUES_EQUAL(initial->SectorMap->Serial, "original");

            // Make a second assignment observable without relying on a race with PDisk startup.
            drive->SetSerialNumber("changed");
            const TIntrusivePtr<TPDiskConfig> refreshed = warden.CreatePDiskConfig(pdisk);
            UNIT_ASSERT(initial->SectorMap == refreshed->SectorMap);
            UNIT_ASSERT_VALUES_EQUAL(refreshed->SectorMap->Serial, "original");
        }));
    }

    CUSTOM_UNIT_TEST(PDiskSchedulerFallbackWarning) {
        TTestActorSystem runtime(1);
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
        };
        runtime.Start();
        auto config = MakeIntrusive<TNodeWardenConfig>();
        const auto wardenId = runtime.Register(CreateBSNodeWarden(config), 1);
        UNIT_ASSERT(runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk pdisk;
            pdisk.SetNodeID(1);
            pdisk.SetPDiskID(1);
            pdisk.SetPDiskGuid(12345);
            pdisk.SetPath("/unused-scheduler-config-test");
            pdisk.MutablePDiskConfig()->SetLowReadWeight(0);
            pdisk.MutablePDiskConfig()->SetDeviceInFlight(32);
            TString warning;
            auto result = warden.CreatePDiskConfig(pdisk, &warning);
            UNIT_ASSERT_STRING_CONTAINS(warning, "LowReadWeight");
            UNIT_ASSERT_VALUES_EQUAL(result->SchedulerCfg.LowReadWeight, LowWeightDefault);
            UNIT_ASSERT_VALUES_EQUAL(result->DeviceInFlight, 32);

            pdisk.MutablePDiskConfig()->SetLowReadWeight(42);
            config->PDiskConfigOverlay.SetLowReadWeight(0);
            result = warden.CreatePDiskConfig(pdisk, &warning);
            UNIT_ASSERT_STRING_CONTAINS(warning, "PDiskConfigOverlay");
            UNIT_ASSERT_VALUES_EQUAL(result->SchedulerCfg.LowReadWeight, 42);
        }));
    }

    CUSTOM_UNIT_TEST(PhysicalChunkSizeConfigPrecedence) {
        TTestActorSystem runtime(1);
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
        };
        runtime.Start();
        auto config = MakeIntrusive<TNodeWardenConfig>();
        const auto wardenId = runtime.Register(CreateBSNodeWarden(config), 1);
        UNIT_ASSERT(runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            struct TCase {
                std::optional<ui32> ChunkSize;
                std::optional<ui32> PhysicalChunkSize;
                std::optional<ui32> OverlayChunkSize;
                std::optional<ui32> OverlayPhysicalChunkSize;
                ui32 ExpectedChunkSize;
                ui32 ExpectedPhysicalChunkSize;
                bool Warning;
            };
            const TCase cases[] = {
                {std::nullopt, 128_MB, std::nullopt, std::nullopt, 128_MB, 128_MB, false},
                {std::nullopt, std::nullopt, std::nullopt, 128_MB, 128_MB, 128_MB, false},
                {64_MB, 128_MB, std::nullopt, std::nullopt, 64_MB, 0, true},
                {std::nullopt, std::nullopt, 64_MB, 128_MB, 64_MB, 0, true},
                {64_MB, std::nullopt, std::nullopt, 128_MB, 64_MB, 0, true},
                {std::nullopt, 128_MB, 64_MB, std::nullopt, 64_MB, 0, true},
                {64_MB, 128_MB, 32_MB, std::nullopt, 32_MB, 0, true},
                {64_MB, 128_MB, std::nullopt, 0, 64_MB, 0, false},
            };
            for (const auto& test : cases) {
                NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk pdisk;
                pdisk.SetNodeID(1);
                pdisk.SetPDiskID(1);
                pdisk.SetPDiskGuid(12345);
                pdisk.SetPath("/unused-physical-chunk-config-test");
                if (test.ChunkSize) {
                    pdisk.MutablePDiskConfig()->SetChunkSize(*test.ChunkSize);
                }
                if (test.PhysicalChunkSize) {
                    pdisk.MutablePDiskConfig()->SetPhysicalChunkSize(*test.PhysicalChunkSize);
                }
                config->PDiskConfigOverlay.Clear();
                if (test.OverlayChunkSize) {
                    config->PDiskConfigOverlay.SetChunkSize(*test.OverlayChunkSize);
                }
                if (test.OverlayPhysicalChunkSize) {
                    config->PDiskConfigOverlay.SetPhysicalChunkSize(*test.OverlayPhysicalChunkSize);
                }
                TString warning;
                const auto result = warden.CreatePDiskConfig(pdisk, &warning);
                UNIT_ASSERT_VALUES_EQUAL(result->ChunkSize, test.ExpectedChunkSize);
                UNIT_ASSERT_VALUES_EQUAL(result->PhysicalChunkSize, test.ExpectedPhysicalChunkSize);
                if (test.Warning) {
                    UNIT_ASSERT_STRING_CONTAINS(warning, "PDiskConfig has both ChunkSize and PhysicalChunkSize");
                    UNIT_ASSERT_STRING_CONTAINS(warning, "ignoring PhysicalChunkSize");
                } else {
                    UNIT_ASSERT_C(warning.empty(), warning);
                }
            }
        }));
    }

    CUSTOM_UNIT_TEST(TestStopAggregatorRemovesReportedStats) {
        TTestActorSystem runtime(1);
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
        };
        runtime.Start();

        TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig(
            new TNodeWardenConfig());
        const TActorId nodeWarden = runtime.Register(CreateBSNodeWarden(nodeWardenConfig.Release()), 1);

        runtime.WrapInActorContext(nodeWarden, [](IActor* wardenActor) {
            auto& warden = *dynamic_cast<NStorage::TNodeWarden*>(wardenActor);
            const TActorId vdiskServiceId = MakeBlobStorageVDiskID(1, 2, 3);

            warden.RunningVDiskServiceIds.insert(vdiskServiceId);
            warden.PerAggregatorInfo.emplace(vdiskServiceId, NStorage::TNodeWarden::TAggregatorInfo{42, {}});

            warden.StopAggregator(vdiskServiceId);

            UNIT_ASSERT(!warden.RunningVDiskServiceIds.contains(vdiskServiceId));
            UNIT_ASSERT(!warden.PerAggregatorInfo.contains(vdiskServiceId));
        });
    }

    CUSTOM_UNIT_TEST(TestSendToInvalidGroupId) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, "", nullptr);

        auto sender = runtime.AllocateEdgeActor(0);

        CreateStoragePool(runtime, "test_storage", "pool-kind-1");
        ui32 groupId = Max<ui32>();

        ui64 tabletId = 1234;
        ui32 generation = 1;
        BlockGroup(runtime, sender, tabletId, groupId, generation, true, NKikimrProto::ERROR);
        Put(runtime, sender, groupId, TLogoBlobID(tabletId, generation, 0, 0, 5, 0), "hello",
                NKikimrProto::EReplyStatus::ERROR);
        CollectGroup(runtime, sender, tabletId, groupId, true, NKikimrProto::EReplyStatus::ERROR);
    }

    CUSTOM_UNIT_TEST(TestBlockEncriptedGroup) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, "", nullptr);

        auto sender0 = runtime.AllocateEdgeActor(0);
        auto sender1 = runtime.AllocateEdgeActor(1);

        CreateStoragePool(runtime, "test_storage", "pool-kind-1");
        ui32 groupId = GetGroupFromPool(runtime, "test_storage");

        ui64 tabletId = 1234;
        ui32 generation = 1;
        BlockGroup(runtime, sender0, tabletId, groupId, generation, true);

        Put(runtime, sender0, groupId, TLogoBlobID(tabletId, generation, 0, 0, 5, 0), "hello", NKikimrProto::EReplyStatus::BLOCKED);
        Put(runtime, sender0, groupId, TLogoBlobID(tabletId, generation+1, 0, 0, 5, 0), "hello");

        BlockGroup(runtime, sender1, tabletId, groupId, generation+2, true);
        Put(runtime, sender1, groupId, TLogoBlobID(tabletId, generation+2, 0, 0, 10, 0), "hellohello", NKikimrProto::EReplyStatus::ERROR);
        Put(runtime, sender1, groupId, TLogoBlobID(tabletId, generation+3, 0, 0, 10, 0), "hellohello", NKikimrProto::EReplyStatus::ERROR);

        Put(runtime, sender0, groupId, TLogoBlobID(tabletId, generation+1, 0, 0, 11, 0), "hello_again", NKikimrProto::EReplyStatus::BLOCKED);

        CollectGroup(runtime, sender1, tabletId, groupId, true);
    }

    void AssertMonitoringExists(TTestBasicRuntime& runtime, ui32 nodeIdx, TString groupName) {
        auto rootStats = runtime.GetDynamicCounters(nodeIdx);
        auto stats = GetServiceCounters(rootStats, "dsproxy_percentile")->GetSubgroup("blobstorageproxy", groupName);
        auto responseStats = stats->GetSubgroup("subsystem", "response");
        auto putTabletStats = responseStats->GetSubgroup("event", "putTabletLog");

        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "putTabletLogAll"), nullptr);
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "putAsyncBlob"), nullptr);
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "putUserData"), nullptr);
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "get"), nullptr);
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "block"), nullptr);
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "discover"), nullptr);
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "indexRestoreGet"), nullptr);
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "range"), nullptr);

        UNIT_ASSERT_UNEQUAL(putTabletStats->FindSubgroup("size", "256"), nullptr);
        UNIT_ASSERT_UNEQUAL(putTabletStats->FindSubgroup("size", "512"), nullptr);
    }

    void AssertMonitoringDoesNotExist(TTestBasicRuntime& runtime, ui32 nodeIdx, TString groupName) {
        auto rootStats = runtime.GetDynamicCounters(nodeIdx);
        auto stats = GetServiceCounters(rootStats, "dsproxy_percentile")->GetSubgroup("blobstorageproxy", groupName);
        auto responseStats = stats->GetSubgroup("subsystem", "response");
        auto putTabletStats = responseStats->GetSubgroup("event", "putTabletLog");

        UNIT_ASSERT_VALUES_EQUAL(responseStats->FindSubgroup("event", "putTabletLogAll"), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(responseStats->FindSubgroup("event", "putAsyncBlob"), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(responseStats->FindSubgroup("event", "putUserData"), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(responseStats->FindSubgroup("event", "get"), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(responseStats->FindSubgroup("event", "discover"), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(responseStats->FindSubgroup("event", "indexRestoreGet"), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(responseStats->FindSubgroup("event", "range"), nullptr);

        UNIT_ASSERT_VALUES_EQUAL(putTabletStats->FindSubgroup("size", "256"), nullptr);
        UNIT_ASSERT_VALUES_EQUAL(putTabletStats->FindSubgroup("size", "512"), nullptr);

        // always send BlockResponseTime
        UNIT_ASSERT_UNEQUAL(responseStats->FindSubgroup("event", "block"), nullptr);
    }

    CUSTOM_UNIT_TEST(TestLimitedKeylessGroupThenNoMonitoring) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, "", nullptr);

        auto sender0 = runtime.AllocateEdgeActor(0);
        auto sender1 = runtime.AllocateEdgeActor(1);

        CreateStoragePool(runtime, "test_storage", "pool-kind-1");

        ui32 generation = 1;
        ui64 tabletId = 1234;
        ui32 groupId = GetGroupFromPool(runtime, "test_storage");
        TString name = Sprintf("%09" PRIu32, groupId);

        BlockGroup(runtime, sender0, tabletId, groupId, generation, true);

        Put(runtime, sender0, groupId, TLogoBlobID(tabletId, generation, 0, 0, 5, 0), "hello", NKikimrProto::EReplyStatus::BLOCKED);
        Put(runtime, sender0, groupId, TLogoBlobID(tabletId, generation+1, 0, 0, 5, 0), "hello");

        BlockGroup(runtime, sender1, tabletId, groupId, generation+2, true);
        Put(runtime, sender1, groupId, TLogoBlobID(tabletId, generation+2, 0, 0, 10, 0), "hellohello", NKikimrProto::EReplyStatus::ERROR);
        Put(runtime, sender1, groupId, TLogoBlobID(tabletId, generation+3, 0, 0, 10, 0), "hellohello", NKikimrProto::EReplyStatus::ERROR);

        Put(runtime, sender0, groupId, TLogoBlobID(tabletId, generation+1, 0, 0, 11, 0), "hello_again", NKikimrProto::EReplyStatus::BLOCKED);

        CollectGroup(runtime, sender1, tabletId, groupId, true);

        AssertMonitoringDoesNotExist(runtime, 1, name); // expect IsLimitedKeyLess on node 1
    }

    CUSTOM_UNIT_TEST(TestUnmonitoredEventsThenNoMonitorings) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, "", nullptr);

        auto sender0 = runtime.AllocateEdgeActor(0);

        CreateStoragePool(runtime, "test_storage", "pool-kind-1");

        ui32 generation = 1;
        ui64 tabletId = 1234;
        ui32 groupId = GetGroupFromPool(runtime, "test_storage");
        TString name = Sprintf("%09" PRIu32, groupId);

        BlockGroup(runtime, sender0, tabletId, groupId, generation, false);
        CollectGroup(runtime, sender0, tabletId, groupId, false);

        AssertMonitoringDoesNotExist(runtime, 0, name);

        BlockGroup(runtime, sender0, tabletId, groupId, generation + 2, true);
        AssertMonitoringExists(runtime, 0, name);

        BlockGroup(runtime, sender0, tabletId, groupId, generation + 3, false);
        AssertMonitoringExists(runtime, 0, name); // it cannot disappear
    }

    CUSTOM_UNIT_TEST(TestSendUsefulMonitoring) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, "", nullptr);

        auto sender0 = runtime.AllocateEdgeActor(0);
        auto sender1 = runtime.AllocateEdgeActor(1);

        CreateStoragePool(runtime, "test_storage", "pool-kind-1");

        ui32 generation = 1;
        ui64 tabletId = 1234;
        ui32 groupId = GetGroupFromPool(runtime, "test_storage");
        TString name = Sprintf("%09" PRIu32, groupId);

        Put(runtime, sender0, groupId, TLogoBlobID(tabletId, generation+1, 0, 0, 5, 0), "hello");
        CollectGroup(runtime, sender1, tabletId, groupId, true);

        AssertMonitoringExists(runtime, 0, name);
    }

    CUSTOM_UNIT_TEST(TestGivenPDiskFormatedWithGuid1AndCreatedWithGuid2WhenYardInitThenError) {
        TTestBasicRuntime runtime(1, false);
        TString pdiskPath = "SectorMap:TestGivenPDiskFormatedWithGuid1AndCreatedWithGuid2WhenYardInitThenError";
        TIntrusivePtr<NPDisk::TSectorMap> sectorMap(new NPDisk::TSectorMap(32ull << 30));
        Setup(runtime, pdiskPath, sectorMap);
        TActorId edge = runtime.AllocateEdgeActor();

        ui64 guid1 = 1;
        ui64 guid2 = 2;
        SafeEntropyPoolRead(&guid1, sizeof(guid1));
        SafeEntropyPoolRead(&guid2, sizeof(guid2));
        UNIT_ASSERT_VALUES_UNEQUAL(guid1, guid2);

        VERBOSE_COUT(" Formatting PDisk with guid1 " << guid1);
        FormatPDiskRandomKeys("", sectorMap->DeviceSize, 32 << 20, guid1, true, sectorMap, false);

        VERBOSE_COUT(" Creating PDisk with guid2 " << guid2);
        ui32 pdiskId = CreatePDisk(runtime, 0, pdiskPath, guid2, 1001, 0);
        runtime.SimulateSleep(TDuration::Seconds(1));

        VERBOSE_COUT(" Verify that PDisk returns ERROR");
        ui32 nodeId = runtime.GetNodeId(0);
        TActorId pdiskActor = MakeBlobStoragePDiskID(nodeId, pdiskId);
        TVDiskID vdiskId;
        runtime.Send(IEventHandle::New(pdiskActor, edge, NActors::NewEvent<NPDisk::TEvYardInit>(1, vdiskId, guid1)), 0);
        auto initResult = runtime.GrabEdgeEventRethrow<NPDisk::TEvYardInitResult>(edge, TDuration::Seconds(1));
        UNIT_ASSERT(initResult && initResult->Get());
        auto record = initResult->Get();
        VERBOSE_COUT(" YardInitResult: " << record->ToString());

        UNIT_ASSERT(record->Status == NKikimrProto::CORRUPTED);
        UNIT_ASSERT(record->ErrorReason.Contains("PDisk is in StateError"));
        UNIT_ASSERT(record->ErrorReason.Contains("guid error"));
        UNIT_ASSERT(record->ErrorReason.Contains(TStringBuilder() << guid1));
        UNIT_ASSERT(record->ErrorReason.Contains(TStringBuilder() << guid2));
    }

    void TestHttpMonForPath(const TString& path) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, "", nullptr);
        auto edge = runtime.AllocateEdgeActor(0);
        TActorId nodeWarden = MakeBlobStorageNodeWardenID(edge.NodeId());
        THttpRequestMock HttpRequest;
        NMonitoring::TMonService2HttpRequest monService2HttpRequest(nullptr, &HttpRequest, nullptr, nullptr, path,
                nullptr);
        runtime.Send(IEventHandle::New(nodeWarden, edge, NActors::NewEvent<NMon::TEvHttpInfo>(monService2HttpRequest)), 0);
        auto httpInfoRes = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(edge, TDuration::Seconds(1));
        UNIT_ASSERT(httpInfoRes && httpInfoRes->Get());
        TStringStream out;
        httpInfoRes->Get()->Output(out);
        UNIT_ASSERT(out.Size());
    }

    void TestStaticServiceSetReplacesObsoletePDiskOnSamePath(ui32 replacementPDiskId) {
        TTestBasicRuntime runtime(1, false);
        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        Setup(runtime, "", nullptr, [](TAppPrepare& app) {
            app.FeatureFlags.SetForceDistconfDisable(true); // this test supplies complete configurations directly
        }, [&](ui32, TNodeWardenConfig& wardenConfig) {
            // Use a real file: a replacement started while the old PDisk holds its lock would never reach
            // the GUID check, because PDisk gives up after a few blocking retries.
            const TString path = runtime.GetTempDir() + "/reprovision.pdisk";
            TFile file(path, CreateAlways | RdWr);
            file.Resize(ui64{16} << 30);
            file.Close();
            FormatPDiskRandomKeys(path, 0, 32 << 20, 1, true, nullptr, false);
            wardenConfig.BlobStorageConfig->MutableServiceSet()->MutablePDisks(0)->SetPath(path);
            config->MutableBlobStorageConfig()->CopyFrom(*wardenConfig.BlobStorageConfig);
        }, /*setupController=*/false, /*strandPDisk=*/false); // the observer below must see the actual PDisk actor

        auto& ss = *config->MutableBlobStorageConfig()->MutableServiceSet();
        UNIT_ASSERT_VALUES_EQUAL(ss.PDisksSize(), 1);
        const ui32 nodeId = runtime.GetNodeId(0);
        const ui64 replacementGuid = 2; // the physical device still contains GUID 1
        const ui32 replacementGroupId = TGroupID(EGroupConfigurationType::Static, DOMAIN_ID, 1).GetRaw();
        std::set<TActorId> oldActors;
        std::set<TActorId> stoppedActors;
        std::set<ui32> vslotsWaitingForError;
        for (const auto& vdisk : ss.GetVDisks()) {
            const auto& loc = vdisk.GetVDiskLocation();
            oldActors.insert(runtime.GetLocalServiceId(MakeBlobStorageVDiskID(nodeId, loc.GetPDiskID(),
                loc.GetVDiskSlotID()), 0));
            vslotsWaitingForError.insert(loc.GetVDiskSlotID());
        }
        const TActorId oldPDiskActor = runtime.GetLocalServiceId(MakeBlobStoragePDiskID(nodeId, 0), 0);
        bool oldPDiskStopped = false;
        bool holdOldPDiskPoison = true;
        TAutoPtr<IEventHandle> oldPDiskPoison;
        const auto previousObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (holdOldPDiskPoison && type == TEvents::TSystem::Poison && ev->GetRecipientRewrite() == oldPDiskActor) {
                oldPDiskPoison = ev.Release();
                return TTestActorRuntime::EEventAction::DROP;
            }
            if (type == TEvents::TEvPoisonTaken::EventType && ev->Sender == oldPDiskActor) {
                oldPDiskStopped = true;
            }
            if (type == TEvents::TEvGone::EventType && oldActors.contains(ev->Sender)) {
                stoppedActors.insert(ev->Sender);
            }
            if (type == TEvStatusUpdate::EventType && !oldActors.contains(ev->Sender)) {
                const auto *msg = ev->Get<TEvStatusUpdate>();
                if (msg->NodeId == nodeId && msg->PDiskId == replacementPDiskId
                        && msg->Status == NKikimrBlobStorage::EVDiskStatus::ERROR) {
                    vslotsWaitingForError.erase(msg->VSlotId);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(previousObserver); };

        ss.MutablePDisks(0)->SetPDiskID(replacementPDiskId);
        ss.MutablePDisks(0)->SetPDiskGuid(replacementGuid);
        auto replaceLocation = [&](auto& loc) {
            loc.SetPDiskID(replacementPDiskId);
            loc.SetPDiskGuid(replacementGuid);
        };
        for (auto& vdisk : *ss.MutableVDisks()) {
            replaceLocation(*vdisk.MutableVDiskLocation());
            vdisk.MutableVDiskID()->SetGroupID(replacementGroupId);
        }
        for (auto& group : *ss.MutableGroups()) {
            group.SetGroupID(replacementGroupId);
            for (auto& ring : *group.MutableRings()) {
                for (auto& domain : *ring.MutableFailDomains()) {
                    for (auto& loc : *domain.MutableVDiskLocations()) {
                        replaceLocation(loc);
                    }
                }
            }
        }

        const auto edge = runtime.AllocateEdgeActor();
        // A single comprehensive update must retire the omitted actors and start the replacement. No replay,
        // manual PDisk insertion, DESTROY record or controller reconnect supplies the missing recovery step.
        runtime.Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), edge,
            NActors::NewEvent<TEvNodeWardenStorageConfig>(config, true, nullptr)), 0);
        runtime.WaitForEdgeEvents([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenStorageConfigConfirm;
        }, {edge});
        TDispatchOptions waitForPoison;
        waitForPoison.CustomFinalCondition = [&] { return bool(oldPDiskPoison); };
        runtime.DispatchEvents(waitForPoison);

        // The replacement has to wait for the old PDisk to unlock the device, however long this takes.
        UNIT_ASSERT(oldPDiskPoison);
        UNIT_ASSERT(runtime.GetLocalServiceId(MakeBlobStoragePDiskID(nodeId, replacementPDiskId), 0)
            == (replacementPDiskId == 0 ? oldPDiskActor : TActorId()));
        holdOldPDiskPoison = false;
        runtime.Send(oldPDiskPoison.Release(), 0);

        // Simulated time can run ahead of the real PDisk I/O threads. Wait for their results and the
        // replacement VDisks' error announcements rather than exhausting a simulated polling budget.
        TDispatchOptions waitForReplacement;
        waitForReplacement.CustomFinalCondition = [&] {
            return oldPDiskStopped && stoppedActors.size() == oldActors.size() && vslotsWaitingForError.empty();
        };
        runtime.DispatchEvents(waitForReplacement);

        for (const auto& vdisk : ss.GetVDisks()) {
            const auto& loc = vdisk.GetVDiskLocation();
            runtime.Send(IEventHandle::New(MakeBlobStorageVDiskID(nodeId, replacementPDiskId, loc.GetVDiskSlotID()),
                edge, new TEvBlobStorage::TEvVStatus(VDiskIDFromVDiskID(vdisk.GetVDiskID()))), 0);
            const auto response = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVStatusResult>(edge,
                TDuration::Seconds(30));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrProto::VDISK_ERROR_STATE);
        }
        runtime.Send(IEventHandle::New(MakeBlobStoragePDiskID(nodeId, replacementPDiskId), edge,
            NActors::NewEvent<NPDisk::TEvYardInit>(1, TVDiskID(replacementGroupId, 1, 0, 0, 0), replacementGuid)), 0);
        const auto init = runtime.GrabEdgeEventRethrow<NPDisk::TEvYardInitResult>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(init);
        UNIT_ASSERT_VALUES_EQUAL(init->Get()->Status, NKikimrProto::CORRUPTED);
        UNIT_ASSERT_STRING_CONTAINS(init->Get()->ErrorReason, "guid error expected# 2 on-disk# 1");
        UNIT_ASSERT(oldPDiskStopped);
        UNIT_ASSERT_VALUES_EQUAL(stoppedActors.size(), oldActors.size());
    }

    CUSTOM_UNIT_TEST(TestStaticServiceSetReplacesObsoletePDiskOnSamePath) {
        TestStaticServiceSetReplacesObsoletePDiskOnSamePath(1000);
    }

    CUSTOM_UNIT_TEST(TestStaticServiceSetReusesObsoletePDiskIdWithNewGuid) {
        TestStaticServiceSetReplacesObsoletePDiskOnSamePath(0);
    }

    CUSTOM_UNIT_TEST(TestStartupConfigDoesNotRetireStaticServices) {
        // When self-management gets turned off on a running node, distconf reports the startup config again.
        TTestBasicRuntime runtime(1, false);
        NKikimrBlobStorage::TNodeWardenServiceSet running;
        Setup(runtime, "", nullptr, [](TAppPrepare& app) {
            app.FeatureFlags.SetForceDistconfDisable(true); // this test supplies configurations directly
        }, [&](ui32, TNodeWardenConfig& wardenConfig) {
            running.CopyFrom(wardenConfig.BlobStorageConfig->GetServiceSet());
        }, /*setupController=*/false, /*strandPDisk=*/false); // the observer below must see the actual actors

        UNIT_ASSERT(running.PDisksSize());
        UNIT_ASSERT(running.VDisksSize());
        UNIT_ASSERT(running.GroupsSize());
        const ui32 nodeId = runtime.GetNodeId(0);
        std::set<TActorId> actors;
        for (const auto& pdisk : running.GetPDisks()) {
            actors.insert(runtime.GetLocalServiceId(MakeBlobStoragePDiskID(nodeId, pdisk.GetPDiskID()), 0));
        }
        for (const auto& vdisk : running.GetVDisks()) {
            const auto& loc = vdisk.GetVDiskLocation();
            actors.insert(runtime.GetLocalServiceId(MakeBlobStorageVDiskID(nodeId, loc.GetPDiskID(),
                loc.GetVDiskSlotID()), 0));
        }
        UNIT_ASSERT(!actors.contains(TActorId()));

        bool poisoned = false;
        const auto previousObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvents::TSystem::Poison && actors.contains(ev->GetRecipientRewrite())) {
                poisoned = true;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(previousObserver); };

        NKikimrBlobStorage::TNodeWardenServiceSet noGroups; // what a v2 cluster has in its startup config
        noGroups.AddAvailabilityDomains(1);
        NKikimrBlobStorage::TNodeWardenServiceSet obsolete; // the VDisks have moved away since the node had started
        obsolete.MutableGroups()->CopyFrom(running.GetGroups());

        const auto edge = runtime.AllocateEdgeActor();
        for (const auto *startup : {&noGroups, &obsolete}) {
            auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
            config->MutableBlobStorageConfig()->MutableServiceSet()->CopyFrom(*startup);
            runtime.Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), edge,
                NActors::NewEvent<TEvNodeWardenStorageConfig>(config, false, nullptr)), 0);
            runtime.WaitForEdgeEvents([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                return ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenStorageConfigConfirm;
            }, {edge});
            runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT(!poisoned);
        }

        // an ejected group would reply NO_GROUP to any request
        SendToBsProxy(runtime, edge, running.GetGroups(0).GetGroupID(), NActors::NewEvent<TEvBlobStorage::TEvStatus>(TInstant::Max()));
        const auto status =runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvStatusResult>(edge, TDuration::Seconds(30));
        UNIT_ASSERT(status);
        UNIT_ASSERT_UNEQUAL(status->Get()->Status, NKikimrProto::NO_GROUP);
    }

    CUSTOM_UNIT_TEST(TestHttpMonPage) {
        TestHttpMonForPath("");
        TestHttpMonForPath("/json/groups");
    }

    void TestObtainPDiskKey(TString pin1, TString pin2) {
        std::unique_ptr<TTempDir> tmp(new TTempDir());
        TString keyfile = Sprintf("%s/key.txt", (*tmp)().data());
        {
            TFileOutput file(keyfile);
            file << "some data";
        }

        NKikimrProto::TKeyConfig keyConfig;
        NKikimrProto::TKeyRecord* keyRecord = keyConfig.AddKeys();
        keyRecord->SetContainerPath(keyfile);
        keyRecord->SetPin(pin1);
        keyRecord->SetId("Key");
        keyRecord->SetVersion(1);

        NPDisk::TMainKey mainKey1;
        UNIT_ASSERT(ObtainPDiskKey(&mainKey1, keyConfig));

        keyRecord->SetPin(pin2);
        NPDisk::TMainKey mainKey2;
        UNIT_ASSERT(ObtainPDiskKey(&mainKey2, keyConfig));

        UNIT_ASSERT_VALUES_EQUAL(mainKey1.Keys.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(mainKey2.Keys.size(), 1);

        if (pin1 == pin2) {
            UNIT_ASSERT_VALUES_EQUAL(mainKey1.Keys[0], mainKey2.Keys[0]);
        } else {
            UNIT_ASSERT_VALUES_UNEQUAL(mainKey1.Keys[0], mainKey2.Keys[0]);
        }
    }

    CUSTOM_UNIT_TEST(ObtainPDiskKeySamePin) {
        TestObtainPDiskKey("pin", "pin");
    }

    // TODO (serg-belyakov): Fix conversion from TEncryption key to PDisk's TKey
    // CUSTOM_UNIT_TEST(ObtainPDiskKeyDifferentPin) {
    //    TestObtainPDiskKey("pin1", "pin2");
    // }

    void TestObtainTenantKey(TString pin1, TString pin2) {
        std::unique_ptr<TTempDir> tmp(new TTempDir());
        TString keyfile = Sprintf("%s/key.txt", (*tmp)().data());
        {
            TFileOutput file(keyfile);
            file << "some data";
        }

        NKikimrProto::TKeyConfig keyConfig;
        NKikimrProto::TKeyRecord* keyRecord = keyConfig.AddKeys();
        keyRecord->SetContainerPath(keyfile);
        keyRecord->SetPin(pin1);
        keyRecord->SetId("Key");
        keyRecord->SetVersion(1);

        TEncryptionKey key1;
        UNIT_ASSERT(ObtainTenantKey(&key1, keyConfig));

        keyRecord->SetPin(pin2);
        TEncryptionKey key2;
        UNIT_ASSERT(ObtainTenantKey(&key2, keyConfig));

        if (pin1 == pin2) {
            UNIT_ASSERT(key1.Key == key2.Key);
        } else {
            UNIT_ASSERT(!(key1.Key == key2.Key));
        }
    }

    CUSTOM_UNIT_TEST(ObtainTenantKeySamePin) {
        TestObtainTenantKey("pin", "pin");
    }

    CUSTOM_UNIT_TEST(ObtainTenantKeyDifferentPin) {
        TestObtainTenantKey("pin1", "pin2");
    }

    Y_UNIT_TEST(TestReceivedPDiskRestartNotAllowed) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
        };
        runtime.Start();

        ui32 nodeId = 1;
        ui32 pdiskId = 1337;
        ui64 cookie = 555;

        auto &appData = runtime.GetNode(1)->AppData;
        appData->DomainsInfo->AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("dom", 1).Release());

        TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig(new TNodeWardenConfig());

        IActor* ac = CreateBSNodeWarden(nodeWardenConfig.Release());

        TActorId nodeWarden = runtime.Register(ac, nodeId);

        auto fakeBSC = runtime.AllocateEdgeActor(nodeId);

        TActorId pdiskActorId = runtime.AllocateEdgeActor(nodeId);
        TActorId pdiskServiceId = MakeBlobStoragePDiskID(nodeId, pdiskId);

        runtime.RegisterService(pdiskServiceId, pdiskActorId);

        runtime.Send(IEventHandle::New(nodeWarden, pdiskActorId, NActors::NewEvent<TEvBlobStorage::TEvAskWardenRestartPDisk>(pdiskId, false), 0, cookie), nodeId);

        auto responseEvent = new TEvBlobStorage::TEvControllerConfigResponse();

        auto res = responseEvent->Record.MutableResponse();
        res->SetSuccess(false);
        res->SetErrorDescription("Fake error");
        runtime.Send(IEventHandle::New(nodeWarden, fakeBSC, responseEvent, 0, 1), nodeId);

        auto evPtr = runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(pdiskActorId);
        auto restartPDiskEv = evPtr->Get();

        UNIT_ASSERT(!restartPDiskEv->RestartAllowed);
        UNIT_ASSERT_STRINGS_EQUAL("Fake error", restartPDiskEv->Details);

        UNIT_ASSERT_EQUAL(pdiskId, restartPDiskEv->PDiskId);
    }

    void TestInferPDiskSlotCount(ui64 driveSize, ui64 unitSizeInBytes, ui32 maxSlots,
            ui32 expectedSlotCount, ui32 expectedSlotSizeInUnits, double expectedRelativeError = 0) {
        TIntrusivePtr<TPDiskConfig> pdiskConfig = new TPDiskConfig("fake_drive", 0, 0, 0);

        NStorage::TNodeWarden::InferPDiskSlotCount(pdiskConfig, driveSize, unitSizeInBytes, maxSlots);

        double unitSizeCalculated = double(driveSize) / pdiskConfig->ExpectedSlotCount / pdiskConfig->SlotSizeInUnits;
        double unitSizeRelativeError =  (unitSizeCalculated - unitSizeInBytes) / unitSizeInBytes;

        VERBOSE_COUT(""
            << " driveSize# " << driveSize
            << " unitSizeInBytes# " << unitSizeInBytes
            << " maxSlots# " << maxSlots
            << " ->"
            << " ExpectedSlotCount# " << pdiskConfig->ExpectedSlotCount
            << " SlotSizeInUnits# " << pdiskConfig->SlotSizeInUnits
            << " relativeError# " << unitSizeRelativeError
        );

        if (expectedSlotCount) {
            UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->ExpectedSlotCount, expectedSlotCount);
        }
        if (expectedSlotSizeInUnits) {
            UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->SlotSizeInUnits, expectedSlotSizeInUnits);
        }

        if (expectedRelativeError > 0) {
            UNIT_ASSERT_LE_C(abs(unitSizeRelativeError), expectedRelativeError,
                TStringBuilder() << "abs(" << unitSizeRelativeError << ") <= " << expectedRelativeError
            );
        }
    }

    CUSTOM_UNIT_TEST(UseFixedVDiskSlotSizeInference) {
        auto config = MakeIntrusive<TPDiskConfig>("fake_drive", ui64{0}, ui32{0}, ui64{0});
        for (const auto& [driveSize, expectedSlots, expectedUnits] : std::vector<std::tuple<ui64, ui32, ui32>>{
                {999, 0, 1}, {1000, 1, 1}, {1500, 1, 1}, {7900, 7, 1}, {16000, 16, 1},
                {24000, 16, 1}, {38000, 16, 2}, {48000, 16, 3}, {77000, 16, 4}}) {
            NStorage::TNodeWarden::InferPDiskSlotCount(config, driveSize, 1000, 16, false);
            const ui32 originalSlots = config->ExpectedSlotCount;
            const ui32 originalUnits = config->SlotSizeInUnits;
            for (bool enabled : {true, false, true, false}) {
                NStorage::TNodeWarden::InferPDiskSlotCount(config, driveSize, 1000, 16, enabled);
                UNIT_ASSERT_VALUES_EQUAL(config->ExpectedSlotCount, enabled ? expectedSlots : originalSlots);
                UNIT_ASSERT_VALUES_EQUAL(config->ExpectedSlotSize, enabled ? 1000 : 0);
                UNIT_ASSERT_VALUES_EQUAL(config->SlotSizeInUnits, enabled ? expectedUnits : originalUnits);
            }
        }
        // 7.6 TB / 200 GB: the control changes 10 four-unit slots to 16 two-unit slots.
        NStorage::TNodeWarden::InferPDiskSlotCount(config, 7'600'000'000'000, 200'000'000'000, 16, false);
        UNIT_ASSERT_VALUES_EQUAL(config->ExpectedSlotCount, 10);
        UNIT_ASSERT_VALUES_EQUAL(config->SlotSizeInUnits, 4);
        NStorage::TNodeWarden::InferPDiskSlotCount(config, 7'600'000'000'000, 200'000'000'000, 16, true);
        UNIT_ASSERT_VALUES_EQUAL(config->ExpectedSlotCount, 16);
        UNIT_ASSERT_VALUES_EQUAL(config->SlotSizeInUnits, 2);
    }

    CUSTOM_UNIT_TEST(TestInferPDiskSlotCountPureFunction) {
        TestInferPDiskSlotCount(7900, 1000, 16, 8, 1u, 0.0125);
        TestInferPDiskSlotCount(8000, 1000, 16, 8, 1u, std::numeric_limits<double>::epsilon());
        TestInferPDiskSlotCount(8100, 1000, 16, 8, 1u, 0.0125);
        TestInferPDiskSlotCount(16000, 1000, 16, 16, 1u, std::numeric_limits<double>::epsilon());
        TestInferPDiskSlotCount(24000, 1000, 16, 12, 2u, std::numeric_limits<double>::epsilon());
        TestInferPDiskSlotCount(31000, 1000, 16, 16, 2u, 0.032);
        TestInferPDiskSlotCount(50000, 1000, 16, 13, 4u, 0.039);
        TestInferPDiskSlotCount(50000, 100, 16, 16, 32u, 0.024);
        TestInferPDiskSlotCount(18000, 200, 16, 11, 8u, 0.023);
        TestInferPDiskSlotCount(200, 1000, 16, 1, 1u, 0.8);
        TestInferPDiskSlotCount(999, 1000, 16, 1, 1u, 0.001);
        TestInferPDiskSlotCount(1499, 1000, 16, 1, 1u, 0.499);
        TestInferPDiskSlotCount(1500, 1000, 16, 2, 1u, 0.25);

        for (ui32 maxSlots = 1; maxSlots <= 24; maxSlots++) {
            for (ui64 i = 1; i <= 1024; i++) {
                // In all cases the relative error doesn't exceed 1/maxSlots
                TestInferPDiskSlotCount(i, 1, maxSlots, 0, 0, 1./maxSlots);
            }
        }

        const size_t c_160GB = 160'000'000'000;
        const size_t c_200GB = 200'000'000'000;
        const size_t c_2000GB = 2000'000'000'000;

        // Some real-world examples
        TestInferPDiskSlotCount(1919'366'987'776, c_200GB, 16, 10, 1u, 0.041); // "Micron_5200_MTFDDAK1T9TDD"
        TestInferPDiskSlotCount(3199'243'124'736, c_200GB, 16, 16, 1u, 0.001); // "SAMSUNG MZWLR3T8HBLS-00007"
        TestInferPDiskSlotCount(6400'161'873'920, c_200GB, 16, 16, 2u, 0.001); // "INTEL SSDPE2KE064T8"
        TestInferPDiskSlotCount(6398'611'030'016, c_200GB, 16, 16, 2u, 0.001); // "INTEL SSDPF2KX076T1"
        TestInferPDiskSlotCount(17999'117'418'496, c_2000GB, 16, 9, 1u, 0.001); // "WDC  WUH721818ALE6L4"

        // Another real-world case
        TestInferPDiskSlotCount(3199'556'648'960, c_160GB, 24, 20, 1u, 0.001);
        TestInferPDiskSlotCount(6399'968'935'936, c_160GB, 24, 20, 2u, 0.001);
        TestInferPDiskSlotCount(17999'117'418'496, c_2000GB, 24, 9, 1u, 0.001);
    }

    auto SetupBallotPDisk(TTestBasicRuntime& runtime, const TString& path, const TIntrusivePtr<NPDisk::TSectorMap>& disk) {
        runtime.SetFastSimulatedTime(false); // PDisk processes metadata on its own thread.
        Setup(runtime, path, disk, [](TAppPrepare& app) {
            app.FeatureFlags.SetForceDistconfDisable(true);
        }, {}, /*setupController=*/false, /*strandPDisk=*/false);
        const auto deadline = TMonotonic::Now() + DEFAULT_DISPATCH_TIMEOUT;
        return runtime.AddObserver<IEventHandle>([deadline, path](auto&) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline, "Timed out waiting for PDisk metadata on " << path);
        });
    }

    Y_UNIT_TEST(DiskBallotPreservesVoteAcrossRootChangeAndRestart) {
        using namespace NKikimrBlobStorage;
        using TWrite = NStorage::TEvNodeWardenWriteMetadata;
        using TResult = NStorage::TEvNodeWardenWriteMetadataResult;

        const TString path = "SectorMap:ballot";
        const auto disk = MakeIntrusive<NPDisk::TSectorMap>(ui64{32} << 30);
        disk->ZeroInit(32);
        TPDiskMetadataRecord initial;
        auto* base = initial.MutableCommittedStorageConfig();
        base->SetGeneration(1);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(base);
        TStorageConfig x = *base;
        x.SetGeneration(6);
        NStorage::SetStorageConfigParent(x, *base);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(&x);
        TStorageConfig y = x;
        y.SetSelfAssemblyUUID("conflicting value");
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(&y);
        TConfigBallot oldRoot;
        oldRoot.SetRound(7);
        ActorIdToProto(TActorId(1, 0, 512, 1), oldRoot.MutableRootId());
        TConfigBallot newRoot;
        newRoot.SetRound(8);
        ActorIdToProto(TActorId(255, 0, 256, 1), newRoot.MutableRootId());

        for (const bool restarted : {false, true}) {
            TTestBasicRuntime runtime(1, false);
            auto timeout = SetupBallotPDisk(runtime, path, disk);
            const auto warden = MakeBlobStorageNodeWardenID(runtime.GetNodeId(0));
            const auto send = [&](TWrite* request) {
                const auto edge = runtime.AllocateEdgeActor();
                runtime.Send(IEventHandle::New(warden, edge, request));
                return edge;
            };
            const auto receive = [&](TActorId edge, bool rejected = false, ui64 higherRound = 0) {
                auto result = runtime.GrabEdgeEventRethrow<TResult>(edge);
                UNIT_ASSERT(result);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, rejected
                    ? NPDisk::EPDiskMetadataOutcome::ERROR : NPDisk::EPDiskMetadataOutcome::OK);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Rejected, rejected);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->HigherRound, higherRound);
                if (higherRound) {
                    UNIT_ASSERT_VALUES_EQUAL(result->Get()->VotePath, path);
                }
                if (rejected) {
                    UNIT_ASSERT(!result->Get()->Record);
                }
                return std::move(result->Get()->Record);
            };
            const auto checkNewRoot = [&] {
                const auto record = receive(send(NActors::NewEvent<TWrite>(path, newRoot, std::nullopt)), false, restarted ? newRoot.GetRound() : 0);
                UNIT_ASSERT(record);
                UNIT_ASSERT_VALUES_EQUAL(record->GetPromisedBallot().SerializeAsString(), newRoot.SerializeAsString());
                UNIT_ASSERT_VALUES_EQUAL(record->GetAcceptedBallot().SerializeAsString(), oldRoot.SerializeAsString());
                UNIT_ASSERT_VALUES_EQUAL(record->GetProposedStorageConfig().SerializeAsString(), x.SerializeAsString());
                UNIT_ASSERT_VALUES_EQUAL(record->GetCommittedStorageConfig().SerializeAsString(), base->SerializeAsString());
            };

            if (restarted) {
                receive(send(NActors::NewEvent<TWrite>(path, oldRoot, std::nullopt)), true, newRoot.GetRound());
                checkNewRoot();
                auto competingRoot = newRoot;
                ActorIdToProto(TActorId(256, 0, 256, 1), competingRoot.MutableRootId());
                receive(send(NActors::NewEvent<TWrite>(path, competingRoot, std::nullopt)));
                receive(send(NActors::NewEvent<TWrite>(path, newRoot, std::nullopt)), true, competingRoot.GetRound());
                receive(send(NActors::NewEvent<TWrite>(path, newRoot, x)), true, competingRoot.GetRound());
                receive(send(NActors::NewEvent<TWrite>(path, competingRoot, x)));
                auto nextRound = competingRoot;
                nextRound.SetRound(competingRoot.GetRound() + 1);
                receive(send(NActors::NewEvent<TWrite>(path, nextRound, std::nullopt)));
                receive(send(NActors::NewEvent<TWrite>(path, competingRoot, x)), true, nextRound.GetRound());
                const auto childOf = [&](const TStorageConfig& parent, ui64 generation) {
                    TStorageConfig child = parent;
                    child.SetGeneration(generation);
                    NStorage::SetStorageConfigParent(child, parent);
                    NStorage::TDistributedConfigKeeper::UpdateFingerprint(&child);
                    return child;
                };
                const auto g3 = childOf(*base, 3);
                const auto g4 = childOf(g3, 4);
                auto chosen = receive(send(NActors::NewEvent<TWrite>(path, nextRound, g4, true)));
                UNIT_ASSERT(chosen);
                UNIT_ASSERT_VALUES_EQUAL(chosen->GetCommittedStorageConfig().GetFingerprint(), base->GetFingerprint());
                UNIT_ASSERT_VALUES_EQUAL(chosen->GetCommitPendingFingerprint(), g4.GetFingerprint());
                UNIT_ASSERT_VALUES_EQUAL(chosen->GetAcceptedBallot().SerializeAsString(), nextRound.SerializeAsString());
                auto recovered = nextRound;
                recovered.SetRound(nextRound.GetRound() + 1);
                const auto prepared = receive(send(NActors::NewEvent<TWrite>(path, recovered, std::nullopt)));
                UNIT_ASSERT(prepared);
                UNIT_ASSERT_VALUES_EQUAL(prepared->GetCommitPendingFingerprint(), g4.GetFingerprint());
                receive(send(NActors::NewEvent<TWrite>(path, recovered, x)), true);
                receive(send(NActors::NewEvent<TWrite>(path, recovered, x, true)), true);
                receive(send(NActors::NewEvent<TWrite>(path, recovered, g4)));
                const auto g5 = childOf(g4, 5);
                const auto child = receive(send(NActors::NewEvent<TWrite>(path, recovered, g5)));
                UNIT_ASSERT(child && child->GetCommitPendingFingerprint().empty());
                UNIT_ASSERT_VALUES_EQUAL(child->GetCommittedStorageConfig().GetFingerprint(), g4.GetFingerprint());
                UNIT_ASSERT_VALUES_EQUAL(child->GetProposedStorageConfig().GetFingerprint(), g5.GetFingerprint());
                ui32 writes = 0;
                auto observeWrites = runtime.AddObserver<NPDisk::TEvWriteMetadata>([&](const auto&) { ++writes; });
                receive(send(NActors::NewEvent<TWrite>(path, nextRound, g4, true)), true, recovered.GetRound());
                {
                    auto uncertain = runtime.AddObserver<NPDisk::TEvReadMetadataResult>([](auto& ev) { ev->Get()->Uncertain = true; });
                    const auto edge = send(NActors::NewEvent<TWrite>(path, recovered, g4, true));
                    const auto result = runtime.GrabEdgeEventRethrow<TResult>(edge);
                    UNIT_ASSERT(result && result->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
                    UNIT_ASSERT(!result->Get()->Rejected && !result->Get()->Record);
                }
                const auto duplicate = receive(send(NActors::NewEvent<TWrite>(path, recovered, g4, true)));
                UNIT_ASSERT(duplicate);
                UNIT_ASSERT_VALUES_EQUAL(duplicate->SerializeAsString(), child->SerializeAsString());
                UNIT_ASSERT_VALUES_EQUAL(writes, 0u);
                const auto pending = receive(send(NActors::NewEvent<TWrite>(path, recovered, g5, true)));
                UNIT_ASSERT(pending && pending->GetCommitPendingFingerprint() == g5.GetFingerprint());
                UNIT_ASSERT_VALUES_EQUAL(writes, 1u);
                const auto repeated = receive(send(NActors::NewEvent<TWrite>(path, recovered, g5, true)));
                UNIT_ASSERT(repeated);
                UNIT_ASSERT_VALUES_EQUAL(repeated->SerializeAsString(), pending->SerializeAsString());
                UNIT_ASSERT_VALUES_EQUAL(writes, 1u);
                const auto later = childOf(childOf(g5, 6), 7);
                const auto advanced = receive(send(NActors::NewEvent<TWrite>(path, recovered, later, true)));
                UNIT_ASSERT(advanced);
                UNIT_ASSERT_VALUES_EQUAL(advanced->GetCommittedStorageConfig().GetFingerprint(), g4.GetFingerprint());
                UNIT_ASSERT_VALUES_EQUAL(advanced->GetCommitPendingFingerprint(), later.GetFingerprint());
                break;
            }
            auto pending = initial;
            pending.MutableProposedStorageConfig()->CopyFrom(x);
            receive(send(NActors::NewEvent<TWrite>(path, pending)));
            receive(send(NActors::NewEvent<TWrite>(path, oldRoot, std::nullopt)), true);
            receive(send(NActors::NewEvent<TWrite>(path, initial)));
            const TString snapshot = initial.SerializeAsString();
            TBlockEvents<NPDisk::TEvWriteMetadata> legacyWrites(runtime, [&](const auto& ev) {
                return TStringBuf(ev->Get()->Metadata) == snapshot;
            });
            const auto legacy = send(NActors::NewEvent<TWrite>(path, initial));
            const auto republish = send(NActors::NewEvent<TWrite>(path, initial, true));
            runtime.WaitFor("two legacy snapshots", [&] { return legacyWrites.size() == 2; });
            legacyWrites.Stop();
            for (const auto& invalidId : {TActorId{}, warden}) {
                auto invalid = oldRoot;
                ActorIdToProto(invalidId, invalid.MutableRootId());
                receive(send(NActors::NewEvent<TWrite>(path, invalid, std::nullopt)), true);
            }
            auto incomplete = oldRoot;
            incomplete.MutableRootId()->ClearRawX2();
            receive(send(NActors::NewEvent<TWrite>(path, incomplete, std::nullopt)), true);
            receive(send(NActors::NewEvent<TWrite>(path, oldRoot, x)), true);
            receive(send(NActors::NewEvent<TWrite>(path, oldRoot, std::nullopt)));
            {
                bool injected = false;
                auto fallback = runtime.AddObserver<NPDisk::TEvReadMetadataResult>([&](auto& ev) {
                    if (!injected && ev->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK) {
                        ev->Get()->Metadata = TRcBuf(initial.SerializeAsString());
                        ev->Get()->Uncertain = true;
                        injected = true;
                    }
                });
                const auto edge = send(NActors::NewEvent<TWrite>(path, oldRoot, x));
                const auto result = runtime.GrabEdgeEventRethrow<TResult>(edge);
                UNIT_ASSERT(result && injected);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::ERROR);
                UNIT_ASSERT(!result->Get()->Rejected && !result->Get()->Record);
            }
            auto wrongParent = x;
            wrongParent.MutablePrevConfig()->SetFingerprint("another parent");
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(&wrongParent);
            receive(send(NActors::NewEvent<TWrite>(path, oldRoot, wrongParent)), true);
            receive(send(NActors::NewEvent<TWrite>(path, oldRoot, x)));
            receive(send(NActors::NewEvent<TWrite>(path, oldRoot, x)));
            receive(send(NActors::NewEvent<TWrite>(path, oldRoot, y)), true);
            TBlockEvents<NPDisk::TEvWriteMetadata> delayed(runtime,
                [](const auto& ev) { return ev->Get()->ExpectedMetadata.has_value(); });
            const auto stale = send(NActors::NewEvent<TWrite>(path, oldRoot, x));
            runtime.WaitFor("old root's conditional write", [&] { return !delayed.empty(); });
            delayed.Stop();
            checkNewRoot();
            delayed.Unblock();
            receive(stale, true, newRoot.GetRound());
            legacyWrites.Unblock();
            receive(legacy, true);
            receive(republish);
        }
    }

    Y_UNIT_TEST(DiskBallotCheckpointPreservesPromiseAcrossRestart) {
        using namespace NKikimrBlobStorage;
        using TWrite = NStorage::TEvNodeWardenWriteMetadata;
        using TResult = NStorage::TEvNodeWardenWriteMetadataResult;

        const TString path = "SectorMap:checkpoint";
        const auto disk = MakeIntrusive<NPDisk::TSectorMap>(8_MB);
        disk->ZeroInit(32);
        TPDiskMetadataRecord initial;
        auto* base = initial.MutableCommittedStorageConfig();
        base->SetGeneration(41);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(base);
        const auto successor = [](const TStorageConfig& parent) {
            TStorageConfig next = parent;
            next.SetGeneration(parent.GetGeneration() + 1);
            NStorage::SetStorageConfigParent(next, parent);
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(&next);
            return next;
        };
        TPDiskMetadataRecord published;
        *published.MutableCommittedStorageConfig() = successor(*base);
        const auto next = successor(published.GetCommittedStorageConfig());
        TConfigBallot promise;
        promise.SetRound(8);
        ActorIdToProto(TActorId(1, 0, 256, 1), promise.MutableRootId());

        for (const bool restarted : {false, true}) {
            TTestBasicRuntime runtime(1, false);
            auto timeout = SetupBallotPDisk(runtime, path, disk);
            const auto warden = MakeBlobStorageNodeWardenID(runtime.GetNodeId(0));
            const auto edge = runtime.AllocateEdgeActor();
            const auto write = [&](TWrite* request, bool rejected = false) {
                runtime.Send(IEventHandle::New(warden, edge, request));
                const auto result = runtime.GrabEdgeEventRethrow<TResult>(edge);
                UNIT_ASSERT(result);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, rejected
                    ? NPDisk::EPDiskMetadataOutcome::ERROR : NPDisk::EPDiskMetadataOutcome::OK);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Rejected, rejected);
                return std::move(result->Get()->Record);
            };
            if (!restarted) {
                auto voting = initial;
                auto* config = voting.MutableCommittedStorageConfig();
                config->MutableSelfManagementConfig()->SetEnabled(true);
                config->MutableSelfManagementConfig()->SetEnableDistconfCommitBarrier(true);
                NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
                write(NActors::NewEvent<TWrite>(path, std::move(voting), true), true);
                runtime.Send(IEventHandle::New(warden, edge, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)));
                const auto empty = runtime.GrabEdgeEventRethrow<NStorage::TEvNodeWardenReadMetadataResult>(edge);
                UNIT_ASSERT(empty && empty->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::NO_METADATA);
                write(NActors::NewEvent<TWrite>(path, initial));
                const auto checkForeignCheckpoints = [&] {
                    for (bool differentAssembly : {false, true}) {
                        auto parent = published.GetCommittedStorageConfig();
                        parent.MutableSelfManagementConfig()->SetEnabled(true);
                        parent.MutableSelfManagementConfig()->SetEnableDistconfCommitBarrier(true);
                        if (differentAssembly) {
                            parent.SetSelfAssemblyUUID("other-assembly");
                        } else {
                            parent.SetClusterUUID("other-cluster");
                        }
                        NStorage::TDistributedConfigKeeper::UpdateFingerprint(&parent);
                        TPDiskMetadataRecord foreign;
                        *foreign.MutableCommittedStorageConfig() = successor(parent);
                        write(NActors::NewEvent<TWrite>(path, std::move(foreign), true), true);
                    }
                };
                checkForeignCheckpoints();
                for (ui64 generation : {40, 41, 42}) {
                    auto oversized = initial;
                    auto* config = oversized.MutableCommittedStorageConfig();
                    config->SetGeneration(generation);
                    NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
                    auto* proposed = oversized.MutableProposedStorageConfig();
                    *proposed = successor(*config);
                    proposed->SetConfigComposite(TString(8_MB, 'x'));
                    NStorage::TDistributedConfigKeeper::UpdateFingerprint(proposed);
                    runtime.Send(IEventHandle::New(warden, edge, NActors::NewEvent<TWrite>(path, std::move(oversized), true)));
                    const auto failed = runtime.GrabEdgeEventRethrow<TResult>(edge);
                    UNIT_ASSERT(failed && failed->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
                    UNIT_ASSERT(!failed->Get()->Rejected && !failed->Get()->Record);
                    const auto retry = generation < base->GetGeneration()
                        ? NStorage::ECheckpointRetry::Superseded : NStorage::ECheckpointRetry::TryNext;
                    UNIT_ASSERT(failed->Get()->CheckpointRetry == retry);
                }
                auto previous = promise;
                previous.SetRound(7);
                write(NActors::NewEvent<TWrite>(path, previous, std::nullopt));
                checkForeignCheckpoints();
                TBlockEvents<NPDisk::TEvWriteMetadata> delayed(runtime,
                    [](const auto& ev) { return ev->Get()->ExpectedMetadata.has_value(); });
                const auto attempt = runtime.AllocateEdgeActor();
                runtime.Send(IEventHandle::New(warden, attempt, NActors::NewEvent<TWrite>(path, published, true)));
                runtime.WaitFor("checkpoint CAS", [&] { return !delayed.empty(); });
                delayed.Stop();
                write(NActors::NewEvent<TWrite>(path, promise, std::nullopt));
                delayed.Unblock();
                auto race = runtime.GrabEdgeEventRethrow<TResult>(attempt);
                UNIT_ASSERT(race && race->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
                UNIT_ASSERT(!race->Get()->Rejected && !race->Get()->Record);
                write(NActors::NewEvent<TWrite>(path, published, true));
                write(NActors::NewEvent<TWrite>(path, promise, next));
                const auto chosen = write(NActors::NewEvent<TWrite>(path, promise, next, true));
                UNIT_ASSERT(chosen);
                UNIT_ASSERT_VALUES_EQUAL(chosen->GetCommitPendingFingerprint(), next.GetFingerprint());
                UNIT_ASSERT_VALUES_EQUAL(chosen->GetCommittedStorageConfig().GetFingerprint(), published.GetCommittedStorageConfig().GetFingerprint());
                continue;
            }
            auto stale = promise;
            stale.SetRound(7);
            write(NActors::NewEvent<TWrite>(path, stale, std::nullopt), true);
            const auto accepted = write(NActors::NewEvent<TWrite>(path, promise, next));
            UNIT_ASSERT(accepted && accepted->GetAcceptedBallot().GetRound() == 8);
            UNIT_ASSERT_VALUES_EQUAL(accepted->GetCommitPendingFingerprint(), next.GetFingerprint());
            UNIT_ASSERT_VALUES_EQUAL(accepted->GetCommittedStorageConfig().GetFingerprint(), published.GetCommittedStorageConfig().GetFingerprint());
            TPDiskMetadataRecord checkpoint;
            auto* config = checkpoint.MutableCommittedStorageConfig();
            config->CopyFrom(next);
            config->SetSelfAssemblyUUID("conflicting value");
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
            write(NActors::NewEvent<TWrite>(path, checkpoint, true), true);
            const auto child = successor(next);
            config->CopyFrom(child);
            config->SetConfigComposite(TString(8_MB, 'x'));
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
            runtime.Send(IEventHandle::New(warden, edge, NActors::NewEvent<TWrite>(path, checkpoint, true)));
            const auto full = runtime.GrabEdgeEventRethrow<TResult>(edge);
            UNIT_ASSERT(full && full->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR && !full->Get()->Rejected);
            UNIT_ASSERT(!full->Get()->Record && full->Get()->CheckpointRetry == NStorage::ECheckpointRetry::TryNext);
            config->CopyFrom(successor(child));
            write(NActors::NewEvent<TWrite>(path, checkpoint, true), true);
            const auto stillAccepted = write(NActors::NewEvent<TWrite>(path, published, true));
            UNIT_ASSERT(stillAccepted);
            UNIT_ASSERT_VALUES_EQUAL(stillAccepted->GetAcceptedBallot().SerializeAsString(), promise.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(stillAccepted->GetProposedStorageConfig().GetFingerprint(), next.GetFingerprint());
            TBlockEvents<NPDisk::TEvWriteMetadata> delayed(runtime,
                [](const auto& ev) { return ev->Get()->ExpectedMetadata.has_value(); });
            const auto attempt = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::New(warden, attempt, NActors::NewEvent<TWrite>(path, promise, child)));
            runtime.WaitFor("child accept CAS", [&] { return !delayed.empty(); });
            delayed.Stop();
            config->CopyFrom(next);
            write(NActors::NewEvent<TWrite>(path, checkpoint, true));
            const auto state = write(NActors::NewEvent<TWrite>(path, promise, std::nullopt));
            UNIT_ASSERT(state && !state->HasAcceptedBallot() && !state->HasProposedStorageConfig());
            UNIT_ASSERT_VALUES_EQUAL(state->GetPromisedBallot().SerializeAsString(), promise.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(state->GetCommittedStorageConfig().GetFingerprint(), next.GetFingerprint());
            delayed.Unblock();
            const auto recovered = runtime.GrabEdgeEventRethrow<TResult>(attempt);
            UNIT_ASSERT(recovered && recovered->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(recovered->Get()->Record->GetAcceptedBallot().SerializeAsString(), promise.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(recovered->Get()->Record->GetProposedStorageConfig().GetFingerprint(), child.GetFingerprint());
            config->CopyFrom(successor(child));
            const auto advanced = write(NActors::NewEvent<TWrite>(path, checkpoint, true));
            UNIT_ASSERT(advanced && !advanced->HasAcceptedBallot() && !advanced->HasProposedStorageConfig());
            UNIT_ASSERT_VALUES_EQUAL(advanced->GetCommittedStorageConfig().GetFingerprint(), config->GetFingerprint());
            UNIT_ASSERT_VALUES_EQUAL(advanced->GetPromisedBallot().SerializeAsString(), promise.SerializeAsString());
        }
    }

    Y_UNIT_TEST_TWIN(VotingExitRetiresBallotBeforeLegacyWrite, minority) {
        using namespace NKikimrBlobStorage;
        using TWrite = NStorage::TEvNodeWardenWriteMetadata;
        using TResult = NStorage::TEvNodeWardenWriteMetadataResult;
        using EOutcome = NPDisk::EPDiskMetadataOutcome;
        const TString path = "SectorMap:voting-exit";
        const auto disk = MakeIntrusive<NPDisk::TSectorMap>(8_MB);
        disk->ZeroInit(32);
        TTestBasicRuntime runtime(1, false);
        auto timeout = SetupBallotPDisk(runtime, path, disk);
        const auto warden = MakeBlobStorageNodeWardenID(runtime.GetNodeId(0));
        const auto write = [&](TWrite* request, bool rejected = false) {
            const auto client = runtime.AllocateEdgeActor();
            if (request->Vote) {
                request->Vote->VotingCluster.emplace("assembly");
            }
            runtime.Send(IEventHandle::New(warden, client, request));
            const auto result = runtime.GrabEdgeEventRethrow<TResult>(client);
            UNIT_ASSERT(result && result->Get()->Outcome == (rejected ? EOutcome::ERROR : EOutcome::OK));
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Rejected, rejected);
            return std::move(result->Get()->Record);
        };
        const auto next = [](const TPDiskMetadataRecord& record, bool voting) {
            const auto& base = record.GetCommittedStorageConfig();
            TPDiskMetadataRecord update;
            auto* config = update.MutableCommittedStorageConfig();
            config->SetGeneration(base.GetGeneration() + 1);
            config->SetSelfAssemblyUUID("assembly");
            config->MutableSelfManagementConfig()->SetEnabled(true);
            config->MutableSelfManagementConfig()->SetEnableDistconfCommitBarrier(voting);
            NStorage::SetStorageConfigParent(*config, base);
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
            return update;
        };
        const auto initial = next({}, false);
        const auto active = next(initial, true);
        const auto disabled = next(active, false);
        write(NActors::NewEvent<TWrite>(path, initial));
        write(NActors::NewEvent<TWrite>(path, active, true));
        TConfigBallot ballot;
        ballot.SetRound(8);
        ActorIdToProto(TActorId(1, 0, 256, 1), ballot.MutableRootId());
        write(NActors::NewEvent<TWrite>(path, ballot, std::nullopt));
        const auto accepted = next(active, minority);
        write(NActors::NewEvent<TWrite>(path, ballot, accepted.GetCommittedStorageConfig()));
        if (minority) {
            auto pending = write(NActors::NewEvent<TWrite>(path, ballot, std::nullopt));
            pending->SetCommitPendingFingerprint(accepted.GetCommittedStorageConfig().GetFingerprint());
            UNIT_ASSERT(!NStorage::StageLegacyCheckpoint(*pending, disabled.GetCommittedStorageConfig()));
        }
        auto foreign = disabled;
        foreign.MutableCommittedStorageConfig()->SetClusterUUID("foreign");
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(foreign.MutableCommittedStorageConfig());
        write(NActors::NewEvent<TWrite>(path, foreign, true), true);
        const auto clean = write(NActors::NewEvent<TWrite>(path, disabled, true));
        UNIT_ASSERT(clean && clean->SerializeAsString() == disabled.SerializeAsString());
        write(NActors::NewEvent<TWrite>(path, ballot, std::nullopt), true);
        auto proposal = disabled;
        *proposal.MutableProposedStorageConfig() = next(disabled, false).GetCommittedStorageConfig();
        write(NActors::NewEvent<TWrite>(path, proposal));
        write(NActors::NewEvent<TWrite>(path, disabled, true), true);
    }

    Y_UNIT_TEST(OfflineMetadataReadRejectsUncertainRecord) {
        TTempDir dir;
        const TString path = dir() + "/pdisk";
        FormatPDiskRandomKeys(path, 1_GB, NPDisk::SmallDiskMaximumChunkSize, 12345, true, nullptr, true);
        NKikimrBlobStorage::TPDiskMetadataRecord record;
        auto* base = record.MutableCommittedStorageConfig();
        base->SetGeneration(41);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(base);
        ui64 offset;
        {
            TTestBasicRuntime runtime(1, false);
            Setup(runtime, path, nullptr, [](TAppPrepare& app) {
                app.FeatureFlags.SetForceDistconfDisable(true);
            }, {}, /*setupController=*/false, /*strandPDisk=*/true);
            const auto edge = runtime.AllocateEdgeActor();
            const auto warden = MakeBlobStorageNodeWardenID(runtime.GetNodeId(0));
            TActorId disk;
            auto observer = runtime.AddObserver<NPDisk::TEvWriteMetadata>([&](const auto& ev) {
                if (TStringBuf(ev->Get()->Metadata) == record.SerializeAsString()) {
                    disk = ev->GetRecipientRewrite();
                }
            });
            using TWrite = NStorage::TEvNodeWardenWriteMetadata;
            const auto write = [&](TWrite* request) {
                runtime.Send(IEventHandle::New(warden, edge, request));
                const auto reply = runtime.GrabEdgeEventRethrow<NStorage::TEvNodeWardenWriteMetadataResult>(edge, TDuration::Seconds(30));
                UNIT_ASSERT(reply && reply->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            };
            write(NActors::NewEvent<TWrite>(path, record));
            auto* promise = record.MutablePromisedBallot();
            promise->SetRound(8);
            ActorIdToProto(TActorId(1, 0, 256, 1), promise->MutableRootId());
            write(NActors::NewEvent<TWrite>(path, *promise, std::nullopt));
            auto* proposal = record.MutableProposedStorageConfig();
            proposal->SetGeneration(42);
            NStorage::SetStorageConfigParent(*proposal, *base);
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(proposal);
            record.MutableAcceptedBallot()->CopyFrom(record.GetPromisedBallot());
            write(NActors::NewEvent<TWrite>(path, *promise, *proposal));
            UNIT_ASSERT(disk);
            runtime.Send(IEventHandle::New(disk, edge, NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::GetPDiskPointer, nullptr)));
            auto pointer = runtime.GrabEdgeEventRethrow<NPDisk::TEvYardControlResult>(edge, TDuration::Seconds(30));
            UNIT_ASSERT(pointer && pointer->Get()->Status == NKikimrProto::OK);
            auto* pdisk = reinterpret_cast<NPDisk::TPDisk*>(pointer->Get()->Cookie);
            TGuard<TMutex> guard(pdisk->StateMutex);
            const auto& slots = pdisk->GetFormattedMeta().Slots;
            const auto slot = std::ranges::find_if(slots, [](const auto& item) { return item.second == NPDisk::NMeta::ESlotState::OCCUPIED; });
            UNIT_ASSERT(slot != slots.end());
            offset = pdisk->Format.Offset(slot->first.ChunkIdx, slot->first.OffsetInSectors) + sizeof(NPDisk::TMetadataHeader);
        }

        const auto read = [&] { return NPDisk::ReadPDiskMetadata(path, {}); };
        const auto checkAccepted = [&] {
            const auto accepted = read();
            UNIT_ASSERT(accepted);
            UNIT_ASSERT_VALUES_EQUAL(accepted->SerializeAsString(), record.SerializeAsString());
        };
        const auto flipByte = [&] {
            TFile device(path, OpenExisting | RdWr);
            ui8 byte;
            UNIT_ASSERT_VALUES_EQUAL(device.Pread(&byte, sizeof(byte), offset), sizeof(byte));
            byte ^= 1;
            device.Pwrite(&byte, sizeof(byte), offset);
            device.Flush();
        };
        checkAccepted();
        flipByte();
        UNIT_ASSERT_EXCEPTION_CONTAINS(read(), yexception, "cannot verify the latest metadata");
        flipByte();
        checkAccepted();
    }

    void WaitForPDiskInitialization(TTestBasicRuntime& runtime, ui32 pdiskId) {
        const auto pdisk = MakeBlobStoragePDiskID(runtime.GetNodeId(0), pdiskId);
        runtime.WaitFor("PDisk service registration", [&] {
            return bool(runtime.GetLocalServiceId(pdisk));
        }, TDuration::Seconds(10));

        // The stranding decorator holds simulated progress until this request
        // completes. Unlike periodic metrics, metadata reads wait for startup.
        const auto sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::New(pdisk, sender, NActors::NewEvent<NPDisk::TEvReadMetadata>()));
        const auto response = runtime.GrabEdgeEventRethrow<NPDisk::TEvReadMetadataResult>(sender);
        const auto outcome = response->Get()->Outcome;
        UNIT_ASSERT_C(outcome == NPDisk::EPDiskMetadataOutcome::OK
            || outcome == NPDisk::EPDiskMetadataOutcome::NO_METADATA,
            "PDisk metadata read failed while waiting for initialization");
    }

    void CheckInferredPDiskSettings(TTestBasicRuntime& runtime, TActorId fakeWhiteboard,
            TActorId fakeNodeWarden, ui32 pdiskId, ui32 expectedSlotCount, ui32 expectedSlotSizeInUnits,
            std::optional<ui64> expectedSlotSize = std::nullopt) {
        WaitForPDiskInitialization(runtime, pdiskId);
        const auto deadline = TMonotonic::Now() + DEFAULT_DISPATCH_TIMEOUT;
        TString lastReport;
        auto timeout = runtime.AddObserver<IEventHandle>([&](auto&) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline,
                "PDisk# " << pdiskId << " settings did not converge: " << lastReport);
        });
        const auto matches = [&](const auto& info) {
            lastReport = info.ShortDebugString();
            return info.GetPDiskId() == pdiskId
                && info.GetState() == NKikimrBlobStorage::TPDiskState::Normal
                && info.GetExpectedSlotCount() == expectedSlotCount
                && info.GetSlotSizeInUnits() == expectedSlotSizeInUnits
                && info.GetExpectedSlotSize() == expectedSlotSize.value_or(0);
        };
        using TWhiteboardUpdate = NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate;
        TWhiteboardUpdate::TPtr whiteboard;
        do {
            whiteboard = runtime.GrabEdgeEventRethrow<TWhiteboardUpdate>(fakeWhiteboard);
        } while (!matches(whiteboard->Get()->Record));
        const auto& pdiskInfo = whiteboard->Get()->Record;
        UNIT_ASSERT(pdiskInfo.HasExpectedSlotCount());
        UNIT_ASSERT(pdiskInfo.HasSlotSizeInUnits());
        UNIT_ASSERT(pdiskInfo.HasAvailableSize());
        UNIT_ASSERT(pdiskInfo.HasTotalSize());
        UNIT_ASSERT(pdiskInfo.HasExpectedSlotSize());
        UNIT_ASSERT(pdiskInfo.HasPDiskUsage());
        UNIT_ASSERT_VALUES_EQUAL(pdiskInfo.GetPDiskUsage(), 0.0);
        UNIT_ASSERT(pdiskInfo.HasPDiskCapacityAlert());
        UNIT_ASSERT_VALUES_EQUAL(pdiskInfo.GetPDiskCapacityAlert(), NKikimrBlobStorage::TPDiskSpaceColor::GREEN);

        TEvBlobStorage::TEvControllerUpdateDiskStatus::TPtr nodeWarden;
        do {
            nodeWarden = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerUpdateDiskStatus>(fakeNodeWarden);
            UNIT_ASSERT_VALUES_EQUAL(nodeWarden->Get()->Record.PDisksMetricsSize(), 1);
        } while (!matches(nodeWarden->Get()->Record.GetPDisksMetrics(0)));
        const auto& metrics = nodeWarden->Get()->Record.GetPDisksMetrics(0);
        UNIT_ASSERT_VALUES_EQUAL(metrics.HasExpectedSlotCount(), expectedSlotCount != 0 || expectedSlotSize.value_or(0) != 0);
        UNIT_ASSERT(metrics.HasSlotSizeInUnits());
        UNIT_ASSERT_VALUES_EQUAL(metrics.HasExpectedSlotSize(), expectedSlotSize.value_or(0) != 0);
        UNIT_ASSERT(metrics.HasPDiskUsage());
        UNIT_ASSERT_VALUES_EQUAL(metrics.GetPDiskUsage(), 0.0);
        UNIT_ASSERT(metrics.HasPDiskCapacityAlert());
        UNIT_ASSERT_VALUES_EQUAL(metrics.GetPDiskCapacityAlert(), NKikimrBlobStorage::TPDiskSpaceColor::GREEN);
    }

    TActorId SetupNodeWardenOnly(TTestBasicRuntime& runtime, bool useFixedVDiskSlotSize = false,
            bool manageStateStorage = false) {
        // Setup logging
        SetupLogging(runtime);
        runtime.SetLogPriority(NKikimrServices::BS_PDISK, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::BS_NODE, NLog::PRI_DEBUG);

        // Initialize runtime
        TAppPrepare app;
        app.AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("dc-1").Release());
        app.AddHive(0);
        SetupPDiskSubsystem(&runtime, true);
        app.InitIcb(runtime.GetNodeCount());
        RegisterSharedControl(app.Icb[0]->PDiskControls.UseFixedVDiskSlotSize,
            0, 0, 1, useFixedVDiskSlotSize);
        runtime.Initialize(app.Unwrap());

        // Setup BSNodeWarden
        TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig(new TNodeWardenConfig());
        if (manageStateStorage) {
            nodeWardenConfig->DomainsConfig = std::make_unique<NKikimrConfig::TDomainsConfig>();
        }
        IActor* nodeWardenActor = CreateBSNodeWarden(nodeWardenConfig.Release());
        TActorId realNodeWarden = runtime.Register(nodeWardenActor, 0);
        runtime.EnableScheduleForActor(realNodeWarden, true);

        // Direct test sends must not overtake the queued bootstrap event.
        TDispatchOptions bootstrap;
        bootstrap.FinalEvents.emplace_back([realNodeWarden](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvents::TSystem::Bootstrap
                && ev.GetRecipientRewrite() == realNodeWarden;
        });
        runtime.DispatchEvents(bootstrap);

        // Communication scheme:
        //                                      .-> fakeNodeWarden -.
        // test -> realNodeWarden -> realPDsik -                     -> test
        //                                      `-> fakeWhiteboard -`
        return realNodeWarden;
    }

    Y_UNIT_TEST(TestDisabledStateStorageReplicaRestartsWhenReenabled) {
        TTestBasicRuntime runtime(1, false);
        const TActorId nodeWarden = SetupNodeWardenOnly(runtime, false, true);
        runtime.SetScheduledEventFilter([](auto&, auto&, auto, auto&) {
            return true;
        });
        const ui32 nodeId = runtime.GetNodeId(0);

        auto makeConfig = [&](ui32 version, ui32 disabledRings) {
            auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
            auto fill = [&](NKikimrConfig::TStateStorageConfig* stateStorage) {
                stateStorage->SetStateStorageVersion(version);
                auto* group = stateStorage->AddRingGroups();
                group->SetNToSelect(3);
                group->SetPileState(NKikimrConfig::TStateStorageConfig::PRIMARY);
                for (ui32 index = 0; index < 3; ++index) {
                    auto* ring = group->AddRing();
                    ring->AddNode(nodeId);
                    ring->SetIsDisabled(disabledRings & 1 << index);
                }
            };
            fill(config->MutableStateStorageConfig());
            fill(config->MutableStateStorageBoardConfig());
            fill(config->MutableSchemeBoardConfig());
            return config;
        };

        auto applyConfig = [&](std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> config) {
            const TActorId sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::New(nodeWarden, sender,
                NActors::NewEvent<TEvNodeWardenStorageConfig>(std::move(config), true, nullptr)));
            runtime.WaitForEdgeEvents([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                return ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenStorageConfigConfirm;
            }, {sender});
        };

        auto config = makeConfig(1, 0);
        const auto info = BuildStateStorageInfo(config->GetStateStorageConfig());
        const TActorId replicaA = info->RingGroups[0].Rings[0].Replicas[0];
        const TActorId replicaB = info->RingGroups[0].Rings[1].Replicas[0];
        const TActorId replicaC = info->RingGroups[0].Rings[2].Replicas[0];

        applyConfig(std::move(config));
        const TActorId firstActorA = runtime.GetLocalServiceId(replicaA, 0);
        UNIT_ASSERT(firstActorA);
        UNIT_ASSERT(runtime.GetLocalServiceId(replicaB, 0));
        UNIT_ASSERT(runtime.GetLocalServiceId(replicaC, 0));

        applyConfig(makeConfig(2, 1 << 0));
        UNIT_ASSERT(!runtime.GetLocalServiceId(replicaA, 0));

        applyConfig(makeConfig(3, 0));
        const TActorId restartedActorA = runtime.GetLocalServiceId(replicaA, 0);
        UNIT_ASSERT(restartedActorA);
        UNIT_ASSERT_UNEQUAL(restartedActorA, firstActorA);

        applyConfig(makeConfig(4, 1 << 1));
        UNIT_ASSERT(runtime.GetLocalServiceId(replicaA, 0));
        UNIT_ASSERT(!runtime.GetLocalServiceId(replicaB, 0));
        UNIT_ASSERT(runtime.GetLocalServiceId(replicaC, 0));
    }

    Y_UNIT_TEST(TestRecoveredSuspendedPileDoesNotBlockMetadata) {
        TTestBasicRuntime runtime(2, false);
        const TActorId nodeWarden = SetupNodeWardenOnly(runtime, false, true);
        runtime.SetScheduledEventFilter([](auto&, auto&, auto, auto&) {
            return true;
        });
        const ui64 tabletId = MakeBSControllerID();
        const TActorId sender = runtime.AllocateEdgeActor();

        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        auto* clusterState = config->MutableClusterState();
        clusterState->SetGeneration(7);
        clusterState->SetGuid(17);
        clusterState->SetPrimaryPile(1);
        clusterState->SetPromotedPile(1);
        clusterState->AddPerPileState(NKikimrBridge::TClusterState::SYNCHRONIZED);
        clusterState->AddPerPileState(NKikimrBridge::TClusterState::SUSPENDED);
        auto fill = [&](NKikimrConfig::TStateStorageConfig* stateStorage) {
            stateStorage->SetStateStorageVersion(1);
            stateStorage->SetClusterStateGeneration(clusterState->GetGeneration());
            stateStorage->SetClusterStateGuid(clusterState->GetGuid());
            for (ui32 pile = 0; pile < 2; ++pile) {
                auto* group = stateStorage->AddRingGroups();
                group->SetBridgePileId(pile + 1);
                group->SetRingGroupActorIdOffset(pile);
                group->SetNToSelect(1);
                // Persisted configurations made by older binaries describe SUSPENDED as SYNCHRONIZED.
                group->SetPileState(pile ? NKikimrConfig::TStateStorageConfig::SYNCHRONIZED
                    : NKikimrConfig::TStateStorageConfig::PRIMARY);
                group->AddRing()->AddNode(runtime.GetNodeId(pile));
            }
        };
        fill(config->MutableStateStorageConfig());
        fill(config->MutableStateStorageBoardConfig());
        fill(config->MutableSchemeBoardConfig());
        const TString originalConfig = config->SerializeAsString();

        auto applyConfig = [&](const std::shared_ptr<NKikimrBlobStorage::TStorageConfig>& current) {
            auto bridgeInfo = std::make_shared<TBridgeInfo>();
            bridgeInfo->Piles.resize(2);
            for (ui32 pile = 0; pile < 2; ++pile) {
                auto& info = bridgeInfo->Piles[pile];
                info.BridgePileId = TBridgePileId::FromPileIndex(pile);
                info.State = current->GetClusterState().GetPerPileState(pile);
                info.StaticNodeIds.push_back(runtime.GetNodeId(pile));
                bridgeInfo->StaticNodeIdToPile.emplace(runtime.GetNodeId(pile), &info);
            }
            bridgeInfo->Piles[0].IsPrimary = true;
            bridgeInfo->PrimaryPile = bridgeInfo->SelfNodePile = &bridgeInfo->Piles[0];
            runtime.Send(IEventHandle::New(nodeWarden, sender,
                NActors::NewEvent<TEvNodeWardenStorageConfig>(current, true, std::move(bridgeInfo))));
            runtime.WaitForEdgeEvents([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                return ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenStorageConfigConfirm;
            }, {sender});
        };
        auto checkReplicas = [&](IEventBase* request, size_t expectedGroups) {
            runtime.Send(IEventHandle::New(MakeStateStorageProxyID(), sender, request));
            auto response = runtime.GrabEdgeEventRethrow<TEvStateStorage::TEvResolveReplicasList>(sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->ReplicaGroups.size(), expectedGroups);
            for (ui32 pile = 0; pile < expectedGroups; ++pile) {
                const auto& group = response->Get()->ReplicaGroups[pile];
                UNIT_ASSERT(group.State == (pile ? ERingGroupState::SYNCHRONIZED : ERingGroupState::PRIMARY));
                UNIT_ASSERT_VALUES_EQUAL(group.Replicas.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(group.Replicas.front().NodeId(), runtime.GetNodeId(pile));
            }
        };
        auto checkAllReplicas = [&](size_t expectedGroups) {
            checkReplicas(NActors::NewEvent<TEvStateStorage::TEvResolveReplicas>(tabletId), expectedGroups);
            checkReplicas(NActors::NewEvent<TEvStateStorage::TEvResolveBoard>("/Root/database"), expectedGroups);
            checkReplicas(NActors::NewEvent<TEvStateStorage::TEvResolveSchemeBoard>("/Root/database"), expectedGroups);
        };

        // The second node has no NodeWarden or replicas. Boot must use the live pile alone.
        applyConfig(config);
        checkAllReplicas(1);
        TEvStateStorage::TProxyOptions options(TEvStateStorage::TProxyOptions::SigSync);
        runtime.Send(IEventHandle::New(MakeStateStorageProxyID(), sender,
            NActors::NewEvent<TEvStateStorage::TEvLookup>(tabletId, 0, options)));
        auto lookup = runtime.GrabEdgeEventRethrow<TEvStateStorage::TEvInfo>(sender);
        UNIT_ASSERT_VALUES_EQUAL(lookup->Get()->Status, NKikimrProto::NODATA);
        runtime.Send(IEventHandle::New(MakeStateStorageProxyID(), sender,
            NActors::NewEvent<TEvStateStorage::TEvLock>(tabletId, 0, sender, 1, lookup->Get()->Signature, options)));
        auto locked = runtime.GrabEdgeEventRethrow<TEvStateStorage::TEvInfo>(sender);
        UNIT_ASSERT_VALUES_EQUAL(locked->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(locked->Get()->CurrentGeneration, 1);
        UNIT_ASSERT(locked->Get()->Locked);

        // A fresh scheme lookup must synchronize with the live pile alone, just like tablet boot.
        // Publish a known path so an absent description cannot hide a partial SchemeBoard sync.
        const auto boardInfo = BuildSchemeBoardInfo(config->GetSchemeBoardConfig());
        const auto replica = boardInfo->RingGroups.front().Rings.front().Replicas.front();
        const ui64 schemeShardId = MakeTabletID(false, 0x840000);
        using namespace NSchemeBoard;
        runtime.Send(IEventHandle::New(replica, sender, new NInternalEvents::TEvHandshakeRequest(schemeShardId, 1)));
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<NInternalEvents::TEvHandshakeResponse>(sender, TDuration::Seconds(10)));

        NKikimrScheme::TEvDescribeSchemeResult describe;
        describe.SetStatus(NKikimrScheme::StatusSuccess);
        describe.SetPath("/Root/database");
        describe.SetPathOwnerId(schemeShardId);
        describe.SetPathId(2);
        auto* self = describe.MutablePathDescription()->MutableSelf();
        self->SetName("database");
        self->SetSchemeshardId(schemeShardId);
        self->SetPathId(2);
        self->SetParentPathId(1);
        self->SetPathVersion(1);
        self->SetPathType(NKikimrSchemeOp::EPathTypeDir);
        self->SetCreateFinished(true);
        auto* domain = describe.MutablePathDescription()->MutableDomainDescription()->MutableDomainKey();
        domain->SetSchemeShard(schemeShardId);
        domain->SetPathId(1);
        auto description = MakeOpaquePathDescription("", describe);
        auto update = NActors::MakeEventUnique<NInternalEvents::TEvUpdateBuilder>(schemeShardId, 1, description);
        update->SetDescribeSchemeResultSerialized(std::move(description.DescribeSchemeResultSerialized));
        update->Record.SetNeedAck(true);
        runtime.Send(IEventHandle::New(replica, sender, update.release()));
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<NSchemeshardEvents::TEvUpdateAck>(sender, TDuration::Seconds(10)));
        runtime.Send(IEventHandle::New(replica, sender, new NInternalEvents::TEvCommitRequest(schemeShardId, 1)));
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<NInternalEvents::TEvCommitResponse>(sender, TDuration::Seconds(10)));

        auto cacheConfig = MakeIntrusive<NSchemeCache::TSchemeCacheConfig>();
        cacheConfig->Counters = new ::NMonitoring::TDynamicCounters;
        cacheConfig->Roots.emplace_back(0, schemeShardId, "Root");
        const auto schemeCache = runtime.Register(CreateSchemeBoardSchemeCache(cacheConfig.Get()));
        runtime.EnableScheduleForActor(schemeCache, true);
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = {"Root", "database"};
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.SyncVersion = true;
        runtime.Send(IEventHandle::New(schemeCache, sender,
            NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(navigate.Release())), 0, true);
        const auto result = runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(sender,
            TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Request->ResultSet.size(), 1);
        const auto& resolved = result->Get()->Request->ResultSet.front();
        UNIT_ASSERT(resolved.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
        UNIT_ASSERT_VALUES_EQUAL(resolved.TableId.PathId.OwnerId, schemeShardId);
        UNIT_ASSERT_VALUES_EQUAL(resolved.TableId.PathId.LocalPathId, 2);
        UNIT_ASSERT_VALUES_EQUAL(config->SerializeAsString(), originalConfig);

        auto synchronized = std::make_shared<NKikimrBlobStorage::TStorageConfig>(*config);
        synchronized->MutableClusterState()->SetPerPileState(1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        synchronized->MutableClusterState()->SetGeneration(8);
        synchronized->MutableClusterState()->SetGuid(18);
        for (auto* stateStorage : {synchronized->MutableStateStorageConfig(),
                synchronized->MutableStateStorageBoardConfig(), synchronized->MutableSchemeBoardConfig()}) {
            stateStorage->SetClusterStateGeneration(8);
            stateStorage->SetClusterStateGuid(18);
        }
        applyConfig(synchronized);
        checkAllReplicas(2);
        UNIT_ASSERT_VALUES_EQUAL(config->SerializeAsString(), originalConfig);
    }

    class TNoReplyPDiskActor : public TActorBootstrapped<TNoReplyPDiskActor> {
        const TActorId Observer;

    public:
        TNoReplyPDiskActor(TActorId observer)
            : Observer(observer)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
        }

        void Handle(NPDisk::TEvSlay::TPtr ev) {
            const auto *msg = ev->Get();
            Send(Observer, NActors::NewEvent<NPDisk::TEvSlay>(msg->VDiskId, msg->SlayOwnerRound, msg->PDiskId, msg->VSlotId));
        }

        STRICT_STFUNC(StateFunc,
            hFunc(NPDisk::TEvSlay, Handle);
            cFunc(TEvents::TSystem::Poison, PassAway);
        )
    };

    class TNoReplyPDiskSubsystem : public IPDiskSubsystem {
        TActorId Observer;

    public:
        void SetObserver(TActorId observer) {
            Observer = observer;
        }

        void Start(const TActorContext& ctx, ui32 pdiskId, const TIntrusivePtr<TPDiskConfig>&,
                const NPDisk::TMainKey&, ui32 poolId, ui32 nodeId) override {
            Y_ABORT_UNLESS(Observer);
            const TActorId actorId = ctx.Register(new TNoReplyPDiskActor(Observer), TMailboxType::HTSwap, poolId);
            ctx.ActorSystem()->RegisterLocalService(MakeBlobStoragePDiskID(nodeId, pdiskId), actorId);
        }
    };

    TActorId SetupNodeWardenForSlayTest(TTestActorSystem& runtime) {
        if (!runtime.SetupNodeSubSystems) {
            runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
                setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
            };
        }
        runtime.Start();

        auto& appData = *runtime.GetNode(1)->AppData;
        appData.DomainsInfo->AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("dom", 1).Release());
        appData.DynamicNameserviceConfig = new TDynamicNameserviceConfig();

        TIntrusivePtr<TNodeWardenConfig> config(new TNodeWardenConfig());
        ObtainStaticKey(&config->StaticKey);
        const TActorId nodeWardenId = runtime.Register(CreateBSNodeWarden(config.Release()), 1);
        runtime.RegisterService(MakeBlobStorageNodeWardenID(1), nodeWardenId);
        runtime.WrapInActorContext(nodeWardenId, [](IActor *actor) {
            dynamic_cast<NStorage::TNodeWarden*>(actor)->Bootstrap();
        });
        return nodeWardenId;
    }

    void AddMetadataTestPDisk(TTestActorSystem& runtime, TActorId wardenId, ui32 pdiskId, const TString& path) {
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            auto& pdisk = NStorage::TNodeWardenTestPeer::AddPDisk(warden, pdiskId);
            pdisk.SetNodeID(1);
            pdisk.SetPDiskID(pdiskId);
            pdisk.SetPath(path);
            pdisk.SetPDiskGuid(pdiskId);
            NStorage::TNodeWardenTestPeer::TrackPath(warden, pdiskId);
        });
    }

    void StopMetadataTestPDisk(TTestActorSystem& runtime, TActorId pdisk) {
        const auto poison = runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(pdisk, false);
        runtime.Send(IEventHandle::New(poison->Sender, pdisk, NActors::NewEvent<TEvents::TEvPoisonTaken>(), 0, poison->Cookie), 1);
        runtime.Sim([&] { return runtime.HasImmediateEvents(); });
    }

    ui32 GetMetadataTestPDiskRefs(TTestActorSystem& runtime, TActorId wardenId, ui32 pdiskId) {
        ui32 refs = 0;
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            refs = NStorage::TNodeWardenTestPeer::GetPDiskRefCount(
                *dynamic_cast<NStorage::TNodeWarden*>(actor), pdiskId);
        });
        return refs;
    }

    void ReplyMetadataTestRead(TTestActorSystem& runtime, const IEventHandle& request, TActorId pdisk, ui64 generation) {
        NKikimrBlobStorage::TPDiskMetadataRecord record;
        record.MutableCommittedStorageConfig()->SetGeneration(generation);
        TString data;
        UNIT_ASSERT(record.SerializeToString(&data));
        runtime.Send(IEventHandle::New(request.Sender, pdisk,
            NActors::NewEvent<NPDisk::TEvReadMetadataResult>(TRcBuf(std::move(data)), 123)), 1);
    }

    CUSTOM_UNIT_TEST(FailedCheckpointCASRetriesAcceptedValue) {
        using TWrite = NStorage::TEvNodeWardenWriteMetadata;
        using TResult = NStorage::TEvNodeWardenWriteMetadataResult;
        using ERetry = NStorage::ECheckpointRetry;
        using EOutcome = NPDisk::EPDiskMetadataOutcome;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const TString path = "/tmp/scripted-metadata-device";
        const ui32 id = 2095;
        AddMetadataTestPDisk(runtime, warden, id, path);
        const auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, id), pdisk);

        NKikimrBlobStorage::TPDiskMetadataRecord old;
        auto* base = old.MutableCommittedStorageConfig();
        base->SetGeneration(1);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(base);
        auto next = old;
        auto* published = next.MutableCommittedStorageConfig();
        published->SetGeneration(2);
        NStorage::SetStorageConfigParent(*published, *base);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(published);

        NKikimrBlobStorage::TConfigBallot ballot;
        ballot.SetRound(8);
        ActorIdToProto(TActorId(1, 0, 256, 1), ballot.MutableRootId());
        UNIT_ASSERT(NStorage::ApplyConfigBallot(old, ballot, nullptr));
        UNIT_ASSERT(NStorage::ApplyConfigBallot(old, ballot, published));
        const auto client = runtime.AllocateEdgeActor(1);
        runtime.Send(IEventHandle::New(warden, client, NActors::NewEvent<TWrite>(path, next, true)), 1);
        const auto guarded = runtime.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadata>(pdisk, false);
        UNIT_ASSERT(guarded->Get()->Guard);
        runtime.Send(IEventHandle::New(guarded->Sender, pdisk,
            NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(EOutcome::ERROR, id, true)), 1);
        const auto read = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        runtime.Send(IEventHandle::New(read->Sender, pdisk,
            NActors::NewEvent<NPDisk::TEvReadMetadataResult>(TRcBuf(old.SerializeAsString()), id)), 1);
        const auto cas = runtime.WaitForEdgeActorEvent({client, pdisk});
        UNIT_ASSERT_VALUES_EQUAL(cas->GetTypeRewrite(), NPDisk::TEvWriteMetadata::EventType);
        const auto& update = *cas->Get<NPDisk::TEvWriteMetadata>();
        UNIT_ASSERT(update.ExpectedMetadata && TStringBuf(*update.ExpectedMetadata) == old.SerializeAsString());
        UNIT_ASSERT(NStorage::ApplyConfigCheckpoint(old, *published));
        UNIT_ASSERT(TStringBuf(update.Metadata) == old.SerializeAsString());
        runtime.Send(IEventHandle::New(cas->Sender, pdisk, NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(EOutcome::ERROR, id, true)), 1);
        const auto result = runtime.WaitForEdgeActorEvent<TResult>(client);
        UNIT_ASSERT(result->Get()->Outcome == EOutcome::ERROR && !result->Get()->Rejected);
        UNIT_ASSERT(result->Get()->CheckpointRetry == ERetry::RetryAccepted);
    }

    enum class EReplicaState { Empty, EmptyVoter, MissedPublications, ConflictingAccept, MissedVotingExit, EmptyAtExit };

    void CheckReplicaRequiresFreshPublicationBeforeCAS(EReplicaState state) {
        using TWrite = NStorage::TEvNodeWardenWriteMetadata;
        using TResult = NStorage::TEvNodeWardenWriteMetadataResult;
        using TQuery = NStorage::TEvNodeConfigInvokeOnRoot;
        using EOutcome = NPDisk::EPDiskMetadataOutcome;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const TString path = "/tmp/scripted-metadata-device";
        const ui32 id = 2095;
        AddMetadataTestPDisk(runtime, warden, id, path);
        auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, id), pdisk);

        NKikimrBlobStorage::TPDiskMetadataRecord checkpoint;
        auto* config = checkpoint.MutableCommittedStorageConfig();
        config->SetGeneration(2);
        config->MutableSelfManagementConfig()->SetEnabled(true);
        config->MutableSelfManagementConfig()->SetEnableDistconfCommitBarrier(true);
        config->AddAllNodes()->SetNodeId(1);
        auto* bs = config->MutableBlobStorageConfig();
        auto* host = bs->MutableDefineBox()->AddHost();
        host->SetEnforcedNodeId(1);
        host->SetHostConfigId(1);
        auto* drives = bs->AddDefineHostConfig();
        drives->SetHostConfigId(1);
        drives->AddDrive()->SetPath(path);
        drives->AddDrive()->SetPath("/dev/voter");
        auto* ss = bs->MutableServiceSet();
        ss->AddGroups()->SetGroupID(0);
        auto* disk = ss->AddPDisks();
        disk->SetNodeID(1);
        disk->SetPDiskID(1);
        disk->SetPDiskGuid(123);
        disk->SetPath("/dev/voter");
        auto* location = ss->AddVDisks()->MutableVDiskLocation();
        location->SetNodeID(1);
        location->SetPDiskID(1);
        location->SetPDiskGuid(123);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);

        NKikimrBlobStorage::TPDiskMetadataRecord previous;
        const bool voter = state == EReplicaState::EmptyVoter;
        if (voter) {
            disk->SetPath(path);
            disk->SetPDiskID(id);
            disk->SetPDiskGuid(id);
            location->SetPDiskID(id);
            location->SetPDiskGuid(id);
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
            for (std::optional<ui64> guid : {std::optional<ui64>{}, std::optional<ui64>{id + 1}}) {
                const auto client = runtime.AllocateEdgeActor(1);
                runtime.Send(IEventHandle::New(warden, client, NActors::NewEvent<TWrite>(path, checkpoint, true)), 1);
                const auto read = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
                runtime.Send(IEventHandle::New(read->Sender, pdisk,
                    NActors::NewEvent<NPDisk::TEvReadMetadataResult>(EOutcome::NO_METADATA, guid)), 1);
                const auto failed = runtime.WaitForEdgeActorEvent<TResult>(client);
                UNIT_ASSERT(failed->Get()->Outcome == EOutcome::ERROR);
                UNIT_ASSERT_VALUES_EQUAL(failed->Get()->Rejected, guid.has_value());
            }
        } else if (state == EReplicaState::EmptyAtExit) {
            const auto parent = *config;
            config->SetGeneration(parent.GetGeneration() + 1);
            config->MutableSelfManagementConfig()->ClearEnableDistconfCommitBarrier();
            NStorage::SetStorageConfigParent(*config, parent);
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
        } else if (state != EReplicaState::Empty) {
            auto* base = previous.MutableCommittedStorageConfig();
            *base = *config;
            base->SetGeneration(1);
            auto* old = base->MutableBlobStorageConfig()->MutableServiceSet();
            old->MutablePDisks(0)->SetPath(path);
            old->MutablePDisks(0)->SetPDiskID(id);
            old->MutablePDisks(0)->SetPDiskGuid(id);
            old->MutableVDisks(0)->MutableVDiskLocation()->SetPDiskID(id);
            old->MutableVDisks(0)->MutableVDiskLocation()->SetPDiskGuid(id);
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(base);
            NStorage::SetStorageConfigParent(*config, *base);
            NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
            NKikimrBlobStorage::TConfigBallot ballot;
            ballot.SetRound(8);
            ActorIdToProto(TActorId(1, 0, 256, 1), ballot.MutableRootId());
            UNIT_ASSERT(NStorage::ApplyConfigBallot(previous, ballot, nullptr));
            if (state == EReplicaState::ConflictingAccept) {
                auto other = *base;
                other.SetGeneration(2);
                NStorage::SetStorageConfigParent(other, *base);
                NStorage::TDistributedConfigKeeper::UpdateFingerprint(&other);
                UNIT_ASSERT(NStorage::ApplyConfigBallot(previous, ballot, &other));
                auto pending = previous;
                UNIT_ASSERT(NStorage::ApplyConfigBallot(pending, ballot, &other, true));
                UNIT_ASSERT(!NStorage::StageReplicaCheckpoint(pending, *config, 1, path));
            } else {
                UNIT_ASSERT(NStorage::ApplyConfigBallot(previous, ballot, config));
                for (ui64 generation : {3, 4}) {
                    const auto parent = *config;
                    config->SetGeneration(generation);
                    if (state == EReplicaState::MissedVotingExit) {
                        config->MutableSelfManagementConfig()->SetEnableDistconfCommitBarrier(false);
                    }
                    NStorage::SetStorageConfigParent(*config, parent);
                    NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
                }
            }
        }
        const TString original = previous.SerializeAsString();
        enum class EReply { Unavailable, NotFresh, Newer, Advance, Confirmed };
        const auto attempt = [&](EReply reply) {
            const auto client = runtime.AllocateEdgeActor(1);
            runtime.Send(IEventHandle::New(warden, client, NActors::NewEvent<TWrite>(path, checkpoint, true)), 1);
            if (state == EReplicaState::MissedVotingExit) {
                const auto guarded = runtime.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadata>(pdisk, false);
                const TRcBuf current(original);
                UNIT_ASSERT(guarded->Get()->Guard && !guarded->Get()->Guard(&current));
                runtime.Send(IEventHandle::New(guarded->Sender, pdisk,
                    NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(EOutcome::ERROR, id, true)), 1);
            }
            const auto read = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
            bool queried = false;
            bool advanced = false;
            NKikimrBlobStorage::TConfigBallot ballot;
            ballot.SetRound(10);
            ActorIdToProto(warden, ballot.MutableRootId());
            runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() != TQuery::EventType || ev->Sender != read->Sender) {
                    return true;
                }
                auto result = std::make_unique<NStorage::TEvNodeConfigInvokeOnRootResult>();
                auto& record = result->Record;
                using TResponse = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
                record.SetStatus(reply == EReply::Unavailable ? TResponse::NO_QUORUM : TResponse::OK);
                record.MutableScepter()->SetNodeId(1);
                const auto& request = ev->Get<TQuery>()->Record;
                if (request.HasAdvanceGeneration()) {
                    UNIT_ASSERT(queried && !advanced && reply == EReply::Advance);
                    UNIT_ASSERT(request.GetAdvanceGeneration().GetRestoreVoterBase().GetFingerprint() == config->GetFingerprint());
                    advanced = true;
                    runtime.Send(IEventHandle::New(ev->Sender, warden, result.release()), node);
                    return false;
                }
                UNIT_ASSERT(request.GetQueryConfig().GetRequireFresh());
                queried = true;
                auto* query = record.MutableQueryConfig();
                query->SetFresh(reply != EReply::NotFresh);
                if (NStorage::IsVotingConfig(*config)) {
                    *query->MutableBallot() = ballot;
                }
                *query->MutableConfig() = *config;
                if (reply == EReply::Newer) {
                    query->MutableConfig()->SetGeneration(config->GetGeneration() + 1);
                    NStorage::TDistributedConfigKeeper::UpdateFingerprint(query->MutableConfig());
                }
                runtime.Send(IEventHandle::New(ev->Sender, warden, result.release()), node);
                return false;
            };
            Y_DEFER { runtime.FilterFunction = {}; };
            auto* result = state == EReplicaState::EmptyAtExit
                ? NActors::NewEvent<NPDisk::TEvReadMetadataResult>(EOutcome::NO_METADATA, id)
                : NActors::NewEvent<NPDisk::TEvReadMetadataResult>(TRcBuf(original), id);
            runtime.Send(IEventHandle::New(read->Sender, pdisk, result), 1);
            const auto event = runtime.WaitForEdgeActorEvent({client, pdisk});
            UNIT_ASSERT(queried);
            if (reply == EReply::Confirmed) {
                UNIT_ASSERT_VALUES_EQUAL(event->GetTypeRewrite(), NPDisk::TEvWriteMetadata::EventType);
                const auto& write = *event->Get<NPDisk::TEvWriteMetadata>();
                UNIT_ASSERT(write.ExpectedMetadata && TStringBuf(*write.ExpectedMetadata) == original);
                auto expected = checkpoint;
                if (voter) {
                    *expected.MutablePromisedBallot() = ballot;
                } else if (previous.HasPromisedBallot() && NStorage::IsVotingConfig(*config)) {
                    *expected.MutablePromisedBallot() = previous.GetPromisedBallot();
                }
                UNIT_ASSERT(TStringBuf(write.Metadata) == expected.SerializeAsString());
                runtime.Send(IEventHandle::New(event->Sender, pdisk, NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(EOutcome::OK, id)), 1);
                UNIT_ASSERT(runtime.WaitForEdgeActorEvent<TResult>(client)->Get()->Outcome == EOutcome::OK);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(event->GetTypeRewrite(), TResult::EventType);
                UNIT_ASSERT(event->Get<TResult>()->Outcome == EOutcome::ERROR);
                UNIT_ASSERT_VALUES_EQUAL(event->Get<TResult>()->Rejected, reply == EReply::Newer);
                if (reply == EReply::Advance) {
                    UNIT_ASSERT(advanced);
                    const auto parent = *config;
                    config->SetGeneration(parent.GetGeneration() + 1);
                    NStorage::SetStorageConfigParent(*config, parent);
                    NStorage::TDistributedConfigKeeper::UpdateFingerprint(config);
                }
            }
        };
        attempt(EReply::Unavailable);
        attempt(EReply::NotFresh);
        attempt(EReply::Newer);
        if (voter) {
            attempt(EReply::Advance);
            pdisk = runtime.AllocateEdgeActor(1);
            runtime.RegisterService(MakeBlobStoragePDiskID(1, id), pdisk);
            attempt(EReply::Advance);
        }
        attempt(EReply::Confirmed);
    }

    CUSTOM_UNIT_TEST(EmptyReplicaRequiresFreshPublicationBeforeCAS) {
        CheckReplicaRequiresFreshPublicationBeforeCAS(EReplicaState::Empty);
    }

    CUSTOM_UNIT_TEST(EmptyVoterRequiresNewGenerationBeforeCAS) {
        CheckReplicaRequiresFreshPublicationBeforeCAS(EReplicaState::EmptyVoter);
    }

    CUSTOM_UNIT_TEST(RetiredVoterRequiresFreshPublicationBeforeCAS) {
        CheckReplicaRequiresFreshPublicationBeforeCAS(EReplicaState::MissedPublications);
    }

    CUSTOM_UNIT_TEST(VoterMissingExitRequiresFreshLegacyCheckpointBeforeCAS) {
        CheckReplicaRequiresFreshPublicationBeforeCAS(EReplicaState::MissedVotingExit);
    }

    CUSTOM_UNIT_TEST(EmptyDiskRequiresFreshVotingExitBeforeCAS) {
        CheckReplicaRequiresFreshPublicationBeforeCAS(EReplicaState::EmptyAtExit);
    }

    CUSTOM_UNIT_TEST(ConflictingAcceptRequiresFreshPublicationBeforeCAS) {
        CheckReplicaRequiresFreshPublicationBeforeCAS(EReplicaState::ConflictingAccept);
    }

    CUSTOM_UNIT_TEST(UncertainMetadataReadReturnsError) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const TString path = "/tmp/scripted-metadata-device";
        const ui32 id = 2095;
        AddMetadataTestPDisk(runtime, warden, id, path);
        const auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, id), pdisk);

        for (const bool empty : {false, true}) {
            const auto client = runtime.AllocateEdgeActor(1);
            runtime.Send(IEventHandle::New(warden, client, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
            const auto request = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
            NKikimrBlobStorage::TPDiskMetadataRecord record;
            if (!empty) {
                record.MutableCommittedStorageConfig()->SetGeneration(1);
            }
            auto read = NActors::MakeEventUnique<NPDisk::TEvReadMetadataResult>(TRcBuf(record.SerializeAsString()), id);
            read->Uncertain = true;
            runtime.Send(IEventHandle::New(request->Sender, pdisk, read.release()), 1);
            const auto result = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(client);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.ByteSizeLong(), 0u);
        }
    }

    CUSTOM_UNIT_TEST(TestMetadataReadAdmissionSurvivesRequesterRetirement) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const ui32 pdiskId = 2095;
        const TString path = "/tmp/scripted-metadata-device";
        AddMetadataTestPDisk(runtime, warden, pdiskId, path);
        const auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdisk);
        ui32 physicalReads = 0;
        runtime.FilterEnqueue = [&](ui32, std::unique_ptr<IEventHandle>& ev, ISchedulerCookie*, TInstant) {
            physicalReads += ev->GetTypeRewrite() == NPDisk::TEvReadMetadata::EventType;
            return true;
        };
        const auto retiredRequester = runtime.AllocateEdgeActor(1);
        runtime.Send(IEventHandle::New(warden, retiredRequester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        const auto blockedRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        runtime.DestroyActor(retiredRequester);
        const auto requester = runtime.AllocateEdgeActor(1);
        for (ui32 attempt = 0; attempt != 100; ++attempt) {
            runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path), 0, attempt), 1);
            const auto response = runtime.WaitForEdgeActorEvent({requester, pdisk});
            UNIT_ASSERT_C(response->GetTypeRewrite() == NStorage::TEvNodeWardenReadMetadataResult::EventType,
                "a retired reader allowed another physical metadata read");
            UNIT_ASSERT(response->Get<NStorage::TEvNodeWardenReadMetadataResult>()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, attempt);
        }
        UNIT_ASSERT_VALUES_EQUAL(physicalReads, 1);
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 1);

        const auto healthyPDisk = runtime.AllocateEdgeActor(1);
        AddMetadataTestPDisk(runtime, warden, pdiskId + 1, path + "-healthy");
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId + 1), healthyPDisk);
        runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path + "-healthy")), 1);
        const auto healthyRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(healthyPDisk, false);
        ReplyMetadataTestRead(runtime, *healthyRead, healthyPDisk, 7);
        const auto healthyResult = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(requester, false);
        UNIT_ASSERT(healthyResult->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(healthyResult->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 7);

        ReplyMetadataTestRead(runtime, *blockedRead, pdisk, 8);
        runtime.Sim([&] { return GetMetadataTestPDiskRefs(runtime, warden, pdiskId) != 0; });
        runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path), 0, 101), 1);
        const auto freshRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        ReplyMetadataTestRead(runtime, *freshRead, pdisk, 9);
        const auto freshResult = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(requester, false);
        UNIT_ASSERT(freshResult->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(freshResult->Cookie, 101);
        UNIT_ASSERT_VALUES_EQUAL(freshResult->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 9);
        UNIT_ASSERT_VALUES_EQUAL(physicalReads, 3);
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 0);
        runtime.FilterEnqueue = {};
    }

    CUSTOM_UNIT_TEST(StalledPDiskBoundsConfigVotes) {
        using TWrite = NStorage::TEvNodeWardenWriteMetadata;
        using TResult = NStorage::TEvNodeWardenWriteMetadataResult;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const TString path = "/tmp/scripted-metadata-device";
        const ui32 id = 2095;
        AddMetadataTestPDisk(runtime, warden, id, path);
        const auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, id), pdisk);
        const auto client = runtime.AllocateEdgeActor(1);
        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        config->SetGeneration(1);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(config.get());
        const auto sendVote = [&](ui64 round, bool commit) {
            NKikimrBlobStorage::TConfigBallot ballot;
            ballot.SetRound(round);
            ActorIdToProto(client, ballot.MutableRootId());
            runtime.Send(IEventHandle::New(warden, client, NActors::NewEvent<TWrite>(path, ballot, commit ? config : nullptr, commit),
                0, round), 1);
        };
        sendVote(1, false);
        const auto prepare = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        sendVote(1, true);
        const auto commit = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        for (ui64 round = 2; round < 12; ++round) {
            sendVote(round, round % 2 == 0);
            const auto response = runtime.WaitForEdgeActorEvent({client, pdisk});
            UNIT_ASSERT_VALUES_EQUAL(response->GetTypeRewrite(), TResult::EventType);
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, round);
            const auto& result = *response->Get<TResult>();
            UNIT_ASSERT_VALUES_EQUAL(result.Outcome, NPDisk::EPDiskMetadataOutcome::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(result.VotePath, path);
            UNIT_ASSERT(!result.Rejected && !result.Record);
        }
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, id), 2);
        for (const auto& actor : {prepare->Sender, commit->Sender}) {
            runtime.Send(IEventHandle::New(actor, pdisk,
                NActors::NewEvent<NPDisk::TEvReadMetadataResult>(NPDisk::EPDiskMetadataOutcome::ERROR, id)), 1);
            runtime.WaitForEdgeActorEvent<TResult>(client, false);
        }
        sendVote(12, false);
        const auto next = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        NKikimrBlobStorage::TPDiskMetadataRecord record;
        record.MutableCommittedStorageConfig()->CopyFrom(*config);
        runtime.Send(IEventHandle::New(next->Sender, pdisk, NActors::NewEvent<NPDisk::TEvReadMetadataResult>(TRcBuf(record.SerializeAsString()), id)), 1);
        const auto write = runtime.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadata>(pdisk, false);
        runtime.Send(IEventHandle::New(write->Sender, pdisk, NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, id)), 1);
        const auto result = runtime.WaitForEdgeActorEvent<TResult>(client);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record->GetPromisedBallot().GetRound(), 12u);
    }

    CUSTOM_UNIT_TEST(TestMetadataReadAdmissionPreservesInterposedWrite) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const ui32 pdiskId = 2095;
        const TString path = "/tmp/scripted-metadata-device";
        AddMetadataTestPDisk(runtime, warden, pdiskId, path);
        const auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdisk);
        const auto oldRequester = runtime.AllocateEdgeActor(1);
        const auto requester = runtime.AllocateEdgeActor(1);
        const auto writer = runtime.AllocateEdgeActor(1);
        runtime.Send(IEventHandle::New(warden, oldRequester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        const auto oldRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        NKikimrBlobStorage::TPDiskMetadataRecord record;
        record.MutableCommittedStorageConfig()->SetGeneration(2);
        runtime.Send(IEventHandle::New(warden, writer, NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record)), 1);
        const auto write = runtime.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadata>(pdisk, false);
        runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        const auto busy = runtime.WaitForEdgeActorEvent({requester, pdisk});
        UNIT_ASSERT(busy->GetTypeRewrite() == NStorage::TEvNodeWardenReadMetadataResult::EventType);
        UNIT_ASSERT(busy->Get<NStorage::TEvNodeWardenReadMetadataResult>()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
        ReplyMetadataTestRead(runtime, *oldRead, pdisk, 1);
        const auto oldResult = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(oldRequester, false);
        UNIT_ASSERT_VALUES_EQUAL(oldResult->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 1);
        runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        const auto freshRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        runtime.Send(IEventHandle::New(write->Sender, pdisk,
            NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, 123)), 1);
        const auto written = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(writer, false);
        UNIT_ASSERT(written->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        ReplyMetadataTestRead(runtime, *freshRead, pdisk, 2);
        const auto freshResult = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(requester, false);
        UNIT_ASSERT(freshResult->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(freshResult->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 2);
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 0);
    }

    void CheckMetadataRetry(bool write) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        Y_DEFER { runtime.FilterEnqueue = {}; };
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const ui32 pdiskId = 2095;
        const TString path = "/tmp/scripted-metadata-device";
        AddMetadataTestPDisk(runtime, warden, pdiskId, path);
        const ui32 requestType = write ? NPDisk::TEvWriteMetadata::EventType : NPDisk::TEvReadMetadata::EventType;
        std::unique_ptr<IEventHandle> undelivered;
        bool holdUndelivered = true;
        runtime.FilterEnqueue = [&](ui32, std::unique_ptr<IEventHandle>& ev, ISchedulerCookie*, TInstant) {
            if (holdUndelivered && ev->GetTypeRewrite() == TEvents::TEvUndelivered::EventType
                    && ev->Get<TEvents::TEvUndelivered>()->SourceType == requestType) {
                holdUndelivered = false;
                undelivered = std::move(ev);
                return false;
            }
            return true;
        };
        const auto requester = runtime.AllocateEdgeActor(1);
        if (write) {
            NKikimrBlobStorage::TPDiskMetadataRecord record;
            record.MutableCommittedStorageConfig()->SetGeneration(3);
            runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record), 0, 57), 1);
        } else {
            runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path), 0, 57), 1);
        }
        runtime.Sim([&] { return !undelivered; });
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 1);
        const auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdisk);
        runtime.Send(undelivered.release(), 1);
        const auto retried = runtime.WaitForEdgeActorEvent({pdisk, requester});
        UNIT_ASSERT_C(retried->GetTypeRewrite() == requestType, "metadata retry did not reach PDisk");
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 1);
        if (write) {
            runtime.Send(IEventHandle::New(retried->Sender, pdisk,
                NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, 123)), 1);
            const auto result = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(requester, false);
            UNIT_ASSERT(result->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 57);
        } else {
            ReplyMetadataTestRead(runtime, *retried, pdisk, 3);
            const auto result = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(requester, false);
            UNIT_ASSERT(result->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 57);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 3);
        }
        runtime.Sim([&] { return runtime.HasImmediateEvents(); });
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 0);
        runtime.FilterEnqueue = {};
    }

    CUSTOM_UNIT_TEST(TestMetadataReadAdmissionRetriesUndelivered) {
        CheckMetadataRetry(false);
    }

    CUSTOM_UNIT_TEST(TestMetadataWriteRetriesUndelivered) {
        CheckMetadataRetry(true);
    }

    CUSTOM_UNIT_TEST(TestMetadataRequestsWaitForDeviceRelease) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(std::make_unique<TNoReplyPDiskSubsystem>());
        };
        Y_DEFER { runtime.FilterFunction = {}; };
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const auto observer = runtime.AllocateEdgeActor(1);
        runtime.WrapInActorContext(warden, [&](IActor*) {
            auto* subsystem = TActivationContext::ActorSystem()->GetSubSystem<IPDiskSubsystem>();
            dynamic_cast<TNoReplyPDiskSubsystem*>(subsystem)->SetObserver(observer);
        });
        const ui32 pdiskId = 2095;
        const TString path = "/tmp/scripted-metadata-device";
        AddMetadataTestPDisk(runtime, warden, pdiskId, path);
        const auto oldPDisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), oldPDisk);
        runtime.WrapInActorContext(warden, [&](IActor* actor) {
            dynamic_cast<NStorage::TNodeWarden*>(actor)->DestroyLocalPDisk(pdiskId);
        });
        const auto poison = runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(oldPDisk, false);

        ui32 reads = 0;
        ui32 writes = 0;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            reads += ev->GetTypeRewrite() == NPDisk::TEvReadMetadata::EventType;
            writes += ev->GetTypeRewrite() == NPDisk::TEvWriteMetadata::EventType;
            return ev->GetTypeRewrite() != NPDisk::TEvReadMetadata::EventType
                && ev->GetTypeRewrite() != NPDisk::TEvWriteMetadata::EventType;
        };
        // An edge actor would crash upon an unexpected early failure of these requests.
        const auto requester = runtime.AllocateEdgeActor(1);
        NKikimrBlobStorage::TPDiskMetadataRecord record;
        runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record)), 1);
        const auto voter = runtime.AllocateEdgeActor(1);
        NKikimrBlobStorage::TConfigBallot ballot;
        ballot.SetRound(1);
        ActorIdToProto(voter, ballot.MutableRootId());
        runtime.Send(IEventHandle::New(warden, voter, NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, ballot, std::nullopt)), 1);
        const auto busy = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(voter);
        UNIT_ASSERT_VALUES_EQUAL(busy->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(busy->Get()->VotePath, path);
        runtime.Sim([&] { return runtime.HasImmediateEvents(); });
        UNIT_ASSERT_VALUES_EQUAL(reads + writes, 0);

        runtime.Send(IEventHandle::New(poison->Sender, oldPDisk, NActors::NewEvent<TEvents::TEvPoisonTaken>(), 0, poison->Cookie), 1);
        runtime.Sim([&] { return !reads || !writes; });
        UNIT_ASSERT_VALUES_EQUAL(reads, 1);
        UNIT_ASSERT_VALUES_EQUAL(writes, 1);
    }

    CUSTOM_UNIT_TEST(TestMetadataReadAdmissionFencesRemovedPDisk) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto warden = SetupNodeWardenForSlayTest(runtime);
        const ui32 pdiskId = 2095;
        const TString path = "/tmp/scripted-metadata-device";
        AddMetadataTestPDisk(runtime, warden, pdiskId, path);
        const auto oldPDisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), oldPDisk);
        const auto oldRequester = runtime.AllocateEdgeActor(1);
        runtime.Send(IEventHandle::New(warden, oldRequester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        const auto oldRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(oldPDisk, false);
        runtime.WrapInActorContext(warden, [&](IActor* actor) {
            dynamic_cast<NStorage::TNodeWarden*>(actor)->DestroyLocalPDisk(pdiskId);
        });
        StopMetadataTestPDisk(runtime, oldPDisk);
        AddMetadataTestPDisk(runtime, warden, pdiskId, path);
        const auto pdisk = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdisk);
        const auto requester = runtime.AllocateEdgeActor(1);
        const auto overlapping = runtime.AllocateEdgeActor(1);
        runtime.Send(IEventHandle::New(warden, requester, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        const auto freshRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
        ReplyMetadataTestRead(runtime, *oldRead, oldPDisk, 1);
        const auto oldResult = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(oldRequester, false);
        UNIT_ASSERT(oldResult->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
        UNIT_ASSERT(!oldResult->Get()->Record.HasCommittedStorageConfig());
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 1);
        runtime.Send(IEventHandle::New(warden, overlapping, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
        const auto busy = runtime.WaitForEdgeActorEvent({overlapping, pdisk});
        UNIT_ASSERT(busy->GetTypeRewrite() == NStorage::TEvNodeWardenReadMetadataResult::EventType);
        UNIT_ASSERT(busy->Get<NStorage::TEvNodeWardenReadMetadataResult>()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
        ReplyMetadataTestRead(runtime, *freshRead, pdisk, 2);
        const auto result = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(requester, false);
        UNIT_ASSERT(result->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 2);
        UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 0);
    }

    void CheckMetadataWriteRetirement(bool replaceBeforeReply) {
        enum class ECompletion { Reply, Undelivered, DelayedBootstrap };
        for (const auto completion : {ECompletion::Reply, ECompletion::Undelivered, ECompletion::DelayedBootstrap}) {
            const bool undelivered = completion == ECompletion::Undelivered;
            const bool delayedBootstrap = completion == ECompletion::DelayedBootstrap;
            if (delayedBootstrap && !replaceBeforeReply) {
                continue;
            }
            TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
            Y_DEFER { runtime.FilterFunction = {}; runtime.FilterEnqueue = {}; };
            const auto warden = SetupNodeWardenForSlayTest(runtime);
            const ui32 pdiskId = 2095;
            const TString path = "/tmp/scripted-metadata-device";
            AddMetadataTestPDisk(runtime, warden, pdiskId, path);
            const auto oldPDisk = runtime.AllocateEdgeActor(1);
            std::unique_ptr<IEventHandle> droppedWrite;
            if (undelivered) {
                runtime.FilterEnqueue = [&](ui32, std::unique_ptr<IEventHandle>& ev, ISchedulerCookie*, TInstant) {
                    if (ev->GetTypeRewrite() == TEvents::TEvUndelivered::EventType
                            && ev->Get<TEvents::TEvUndelivered>()->SourceType == NPDisk::TEvWriteMetadata::EventType) {
                        droppedWrite = std::move(ev);
                        return false;
                    }
                    return true;
                };
            } else {
                runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), oldPDisk);
            }
            std::unique_ptr<IEventHandle> heldBootstrap;
            if (delayedBootstrap) {
                runtime.Sim([&] { return runtime.HasImmediateEvents(); });
                runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                    if (ev->GetTypeRewrite() == TEvents::TSystem::Bootstrap && ev->Sender == warden) {
                        heldBootstrap = std::move(ev);
                        return false;
                    }
                    return true;
                };
            }
            const auto oldRequester = runtime.AllocateEdgeActor(1);
            NKikimrBlobStorage::TPDiskMetadataRecord record;
            record.MutableCommittedStorageConfig()->SetGeneration(1);
            runtime.Send(IEventHandle::New(warden, oldRequester,
                NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record), 0, 71), 1);
            std::unique_ptr<IEventHandle> oldWrite;
            if (delayedBootstrap) {
                runtime.Sim([&] { return !heldBootstrap; });
                runtime.FilterFunction = {};
            } else if (undelivered) {
                runtime.Sim([&] { return !droppedWrite; });
                runtime.FilterEnqueue = {};
            } else {
                oldWrite = runtime.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadata>(oldPDisk, false);
            }
            UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 1);
            runtime.WrapInActorContext(warden, [&](IActor* actor) {
                dynamic_cast<NStorage::TNodeWarden*>(actor)->ApplyServiceSetPDisks();
            });
            if (undelivered) {
                runtime.Sim([&] { return runtime.HasImmediateEvents(); });
            } else {
                StopMetadataTestPDisk(runtime, oldPDisk);
            }

            const auto requester = runtime.AllocateEdgeActor(1);
            const auto reader = runtime.AllocateEdgeActor(1);
            TActorId pdisk;
            std::unique_ptr<TEventHandle<NPDisk::TEvWriteMetadata>> freshWrite;
            std::unique_ptr<TEventHandle<NPDisk::TEvReadMetadata>> freshRead;
            auto startReplacement = [&] {
                AddMetadataTestPDisk(runtime, warden, pdiskId, path);
                pdisk = runtime.AllocateEdgeActor(1);
                runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdisk);
                record.MutableCommittedStorageConfig()->SetGeneration(2);
                runtime.Send(IEventHandle::New(warden, requester,
                    NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record), 0, 72), 1);
                freshWrite = runtime.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadata>(pdisk, false);
                runtime.Send(IEventHandle::New(warden, reader,
                    NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path), 0, 73), 1);
                freshRead = runtime.WaitForEdgeActorEvent<NPDisk::TEvReadMetadata>(pdisk, false);
                UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 2);
            };
            if (replaceBeforeReply) {
                startReplacement();
            }
            if (delayedBootstrap) {
                runtime.Send(heldBootstrap.release(), 1);
                oldWrite = runtime.WaitForEdgeActorEvent({oldPDisk, pdisk, oldRequester});
                UNIT_ASSERT_C(oldWrite->GetTypeRewrite() == NPDisk::TEvWriteMetadata::EventType
                    && oldWrite->GetRecipientRewrite() == oldPDisk, "old write reached the replacement PDisk");
            }
            if (undelivered) {
                runtime.Send(droppedWrite.release(), 1);
            } else {
                runtime.Send(IEventHandle::New(oldWrite->Sender, oldPDisk,
                    NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, 123)), 1);
            }
            const auto stale = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(oldRequester, false);
            runtime.Sim([&] { return runtime.HasImmediateEvents(); });
            if (replaceBeforeReply) {
                UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 2);
            }
            UNIT_ASSERT(stale->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
            UNIT_ASSERT(!stale->Get()->Guid);
            UNIT_ASSERT_VALUES_EQUAL(stale->Cookie, 71);
            if (!replaceBeforeReply) {
                startReplacement();
            }
            UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 2);

            runtime.Send(IEventHandle::New(freshWrite->Sender, pdisk,
                NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, 123)), 1);
            const auto written = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(requester, false);
            UNIT_ASSERT(written->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(written->Get()->Guid.value(), 123);
            UNIT_ASSERT_VALUES_EQUAL(written->Cookie, 72);
            UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 1);
            ReplyMetadataTestRead(runtime, *freshRead, pdisk, 2);
            const auto read = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(reader, false);
            UNIT_ASSERT(read->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(read->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 2);
            UNIT_ASSERT_VALUES_EQUAL(read->Cookie, 73);
            UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 0);

            record.MutableCommittedStorageConfig()->SetGeneration(3);
            runtime.Send(IEventHandle::New(warden, requester,
                NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record), 0, 74), 1);
            const auto nextWrite = runtime.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadata>(pdisk, false);
            runtime.Send(IEventHandle::New(nextWrite->Sender, pdisk,
                NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, 123)), 1);
            const auto next = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(requester, false);
            UNIT_ASSERT(next->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(next->Cookie, 74);
            UNIT_ASSERT_VALUES_EQUAL(GetMetadataTestPDiskRefs(runtime, warden, pdiskId), 0);
        }
    }

    CUSTOM_UNIT_TEST(TestMetadataWriteAfterRemoval) {
        CheckMetadataWriteRetirement(false);
    }

    CUSTOM_UNIT_TEST(TestMetadataWriteAfterReplacement) {
        CheckMetadataWriteRetirement(true);
    }


    void SetSlayTestVDisk(NStorage::TNodeWarden::TVDiskRecord& record, ui32 nodeId, ui32 pdiskId,
            ui32 vdiskSlotId, const TVDiskID& vdiskId) {
        auto *location = record.Config.MutableVDiskLocation();
        location->SetNodeID(nodeId);
        location->SetPDiskID(pdiskId);
        location->SetVDiskSlotID(vdiskSlotId);
        VDiskIDFromVDiskID(vdiskId, record.Config.MutableVDiskID());
    }

    CUSTOM_UNIT_TEST(TestRealmFailureTransitionRestartsVDisk) {
        using TNodeWarden = NStorage::TNodeWarden;
        using TFailRealm = NKikimrBlobStorage::TDataCenterState;
        using TGroupState = NKikimrBlobStorage::TGroupState;
        for (const auto [before, after] : {
                std::pair{TFailRealm::INCLUDED, TFailRealm::LEAVING}, {TFailRealm::LEAVING, TFailRealm::INCLUDED},
                {TFailRealm::LEAVING, TFailRealm::EXCLUDED}, {TFailRealm::EXCLUDED, TFailRealm::RECOVERING},
                {TFailRealm::EXCLUDED, TFailRealm::EXCLUDED}, {TFailRealm::INCLUDED, TFailRealm::RECOVERING}}) {
            TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
            const auto wardenId = SetupNodeWardenForSlayTest(runtime);
            const TNodeWarden::TVSlotId slot(1, 2095, 1);
            const TVDiskID vdiskId(100595, 1, 1, 0, 0);
            const auto actorId = runtime.AllocateEdgeActor(1);
            auto makeInfo = [&](ui32 generation, EMirror3dcFailRealmState state) {
                TBlobStorageGroupInfo::TDynamicInfo dynamic(vdiskId.GroupID, generation);
                dynamic.Mirror3dcState = {
                    state == TFailRealm::EXCLUDED ? TGroupState::DC_FAILURE_INV1
                        : state == TFailRealm::LEAVING ? TGroupState::DC_FAILURE
                        : state == TFailRealm::RECOVERING ? TGroupState::DC_RECOVERY_INV1 : TGroupState::NORMAL,
                    {TFailRealm::INCLUDED, state, TFailRealm::INCLUDED}};
                for (ui32 i = 0; i < 9; ++i) {
                    dynamic.PushBackActorId(slot.GetVDiskServiceId());
                }
                return MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupInfo::TTopology(
                    TBlobStorageGroupType::ErasureMirror3dc, 3, 3, 1), std::move(dynamic), "");
            };
            runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
                auto& warden = *static_cast<TNodeWarden*>(actor);
                auto& group = warden.Groups[vdiskId.GroupID.GetRawId()];
                group.Group.emplace();
                group.Info = makeInfo(2, after);
                auto& record = warden.LocalVDisks[slot];
                SetSlayTestVDisk(record, 1, slot.PDiskId, 1, vdiskId);
                auto oldInfo = makeInfo(1, before);
                record.RuntimeData.emplace(TNodeWarden::TVDiskRecord::TRuntimeData{
                    .GroupInfo = oldInfo,
                    .ActorId = actorId,
                    .ServiceId = slot.GetVDiskServiceId(),
                    .OrderNumber = oldInfo->GetOrderNumber(TVDiskIdShort(vdiskId)),
                    .DonorMode = false,
                    .ReadOnly = false,
                    .DDisk = false,
                });
                group.VDisksOfGroup.PushBack(&record);
                warden.VDiskIdByActor.emplace(actorId, slot);
                warden.UpdateGroupInfoForDisk(record, group.Info);
                const bool restart = (before == TFailRealm::EXCLUDED) != (after == TFailRealm::EXCLUDED);
                UNIT_ASSERT_VALUES_EQUAL(record.RuntimeData.has_value(), !restart);
                UNIT_ASSERT_VALUES_EQUAL(record.ShutdownPending, restart);
                UNIT_ASSERT_VALUES_EQUAL(record.RestartAfterShutdown, restart);
                UNIT_ASSERT(!group.VDisksOfGroup.Empty());
                UNIT_ASSERT(warden.SlayInFlight.empty());
                if (restart) {
                    UNIT_ASSERT_VALUES_EQUAL(record.ShutdownActorId, actorId);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(record.RuntimeData->GroupInfo->GroupGeneration, 2);
                }
            });
            if ((before == TFailRealm::EXCLUDED) != (after == TFailRealm::EXCLUDED)) {
                runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(actorId, false);
            }
        }
    }

    CUSTOM_UNIT_TEST(TestVDiskOfEjectedGroupDoesNotStart) {
        using TNodeWarden = NStorage::TNodeWarden;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto wardenId = SetupNodeWardenForSlayTest(runtime);
        const TVDiskID vdiskId(100595, 1, 1, 0, 0);
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *static_cast<TNodeWarden*>(actor);
            warden.EjectGroup(vdiskId.GroupID.GetRawId());
            // The slot can outlive its group until BSC reports its destruction, so it must not reach any
            // of the checks done for a running VDisk, including the one for its underlying PDisk.
            auto& record = warden.LocalVDisks[TNodeWarden::TVSlotId(1, 2095, 1)];
            SetSlayTestVDisk(record, 1, 2095, 1, vdiskId);
            warden.StartLocalVDiskActor(record);
            UNIT_ASSERT(!record.RuntimeData);
        });
    }

    CUSTOM_UNIT_TEST(TestFailedRealmVDiskStartsInErrorState) {
        using TNodeWarden = NStorage::TNodeWarden;
        using TFailRealm = NKikimrBlobStorage::TDataCenterState;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto wardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 pdiskId = 2095;
        const TNodeWarden::TVSlotId slot(1, pdiskId, 1);
        const TVDiskID vdiskId(100595, 1, 1, 0, 0);
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *static_cast<TNodeWarden*>(actor);
            auto& pdisk = NStorage::TNodeWardenTestPeer::AddPDisk(warden, pdiskId);
            pdisk.SetNodeID(1);
            pdisk.SetPDiskID(pdiskId);
            pdisk.SetPDiskGuid(123);
            auto& group = warden.Groups[vdiskId.GroupID.GetRawId()];
            group.Group.emplace();
            TBlobStorageGroupInfo::TDynamicInfo dynamic(vdiskId.GroupID, 1);
            dynamic.Mirror3dcState = {NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1,
                {TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::INCLUDED}};
            for (ui32 i = 0; i < 9; ++i) {
                dynamic.PushBackActorId(slot.GetVDiskServiceId());
            }
            group.Info = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupInfo::TTopology(
                TBlobStorageGroupType::ErasureMirror3dc, 3, 3, 1), std::move(dynamic), "");
            auto& record = warden.LocalVDisks[slot];
            SetSlayTestVDisk(record, 1, pdiskId, 1, vdiskId);
            record.Config.MutableVDiskLocation()->SetPDiskGuid(123);

            warden.StartLocalVDiskActor(record);
            UNIT_ASSERT(record.RuntimeData);
            UNIT_ASSERT(!group.VDisksOfGroup.Empty());
            UNIT_ASSERT(!warden.VDiskIdByActor.empty());
            UNIT_ASSERT(warden.SlayInFlight.empty());
        });
        const auto deadline = runtime.GetClock() + TDuration::Seconds(5);
        runtime.Sim([&] {
            UNIT_ASSERT(runtime.GetClock() < deadline);
            bool ready = false;
            runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
                const auto& warden = *static_cast<TNodeWarden*>(actor);
                ready = warden.LocalVDisks.at(slot).Status == NKikimrBlobStorage::EVDiskStatus::ERROR;
            });
            return !ready;
        });
        const TActorId edge = runtime.AllocateEdgeActor(1);
        for (ui32 generation : {0u, 1u, 2u}) {
            TVDiskID target = vdiskId;
            target.GroupGeneration = generation;
            runtime.Send(IEventHandle::New(slot.GetVDiskServiceId(), edge,
                new TEvBlobStorage::TEvVStatus(target)), 1);
            const std::unique_ptr<TEventHandle<TEvBlobStorage::TEvVStatusResult>> response =
                runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatusResult>(edge, false);
            const NKikimrProto::EReplyStatus expected = generation == vdiskId.GroupGeneration
                ? NKikimrProto::ERROR : NKikimrProto::RACE;
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), expected);
            UNIT_ASSERT_VALUES_EQUAL(VDiskIDFromVDiskID(response->Get()->Record.GetVDiskID()), vdiskId);
        }
    }

    CUSTOM_UNIT_TEST(TestSlayCompletesWhenPDiskIsDestroyedBeforeReply) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(std::make_unique<TNoReplyPDiskSubsystem>());
        };
        const TActorId nodeWardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 nodeId = 1;
        const ui32 pdiskId = 2007;
        const ui32 vdiskSlotId = 10;
        const NStorage::TNodeWarden::TVSlotId vslotId(nodeId, pdiskId, vdiskSlotId);
        const TVDiskID vdiskId(100507, 15, 0, 0, 0);
        const TActorId slayObserver = runtime.AllocateEdgeActor(nodeId);
        runtime.WrapInActorContext(nodeWardenId, [slayObserver](IActor*) {
            auto* subsystem = TActivationContext::ActorSystem()->GetSubSystem<IPDiskSubsystem>();
            dynamic_cast<TNoReplyPDiskSubsystem*>(subsystem)->SetObserver(slayObserver);
        });

        NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk pdisk;
        pdisk.SetNodeID(nodeId);
        pdisk.SetPDiskID(pdiskId);
        pdisk.SetPath("slay-test-pdisk");
        pdisk.SetPDiskGuid(1);
        pdisk.SetPDiskCategory(0);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            nodeWarden.StartLocalPDisk(pdisk, false);

            NStorage::TNodeWarden::TVDiskRecord record;
            SetSlayTestVDisk(record, nodeId, pdiskId, vdiskSlotId, vdiskId);
            nodeWarden.Slay(record, NStorage::TNodeWarden::ESlayAction::DESTROY);
            UNIT_ASSERT(nodeWarden.SlayInFlight.contains(vslotId));
        });

        auto slay = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(slayObserver, false);
        UNIT_ASSERT_VALUES_EQUAL(slay->Get()->VDiskId, vdiskId);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            const auto it = nodeWarden.SlayInFlight.find(vslotId);
            UNIT_ASSERT(it != nodeWarden.SlayInFlight.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second.Round, slay->Get()->SlayOwnerRound);

            nodeWarden.DestroyLocalPDisk(pdiskId);

            UNIT_ASSERT(!nodeWarden.SlayInFlight.contains(vslotId));
        });

        const TActorId probeActor = runtime.AllocateEdgeActor(nodeId);
        runtime.Send(IEventHandle::New(nodeWardenId, MakeBlobStoragePDiskID(nodeId, pdiskId),
            NActors::NewEvent<NPDisk::TEvSlayResult>(NKikimrProto::OK, 0, vdiskId, slay->Get()->SlayOwnerRound,
                pdiskId, vdiskSlotId, TString{})), nodeId);
        runtime.Send(IEventHandle::New(probeActor, nodeWardenId, NActors::NewEvent<TEvents::TEvWakeup>()), nodeId);
        runtime.WaitForEdgeActorEvent<TEvents::TEvWakeup>(probeActor);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            UNIT_ASSERT(!nodeWarden.SlayInFlight.contains(vslotId));
        });
    }

    CUSTOM_UNIT_TEST(TestUnconfirmedSlayIsRetriedByTimer) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const TActorId nodeWardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 nodeId = 1;
        const ui32 pdiskId = 2004;
        const ui32 vdiskSlotId = 7;
        const NStorage::TNodeWarden::TVSlotId vslotId(nodeId, pdiskId, vdiskSlotId);
        const TVDiskID vdiskId(100504, 12, 0, 0, 0);
        const TActorId pdiskActor = runtime.AllocateEdgeActor(nodeId);
        runtime.RegisterService(MakeBlobStoragePDiskID(nodeId, pdiskId), pdiskActor);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            auto [it, inserted] = nodeWarden.SlayInFlight.emplace(vslotId,
                NStorage::TNodeWarden::TSlayInFlight{vdiskId, NStorage::TNodeWarden::ESlayAction::WIPE});
            UNIT_ASSERT(inserted);
            nodeWarden.IssueSlay(vslotId, it->second);
        });

        auto first = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);
        auto retry = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->VDiskId, vdiskId);
        UNIT_ASSERT_UNEQUAL(retry->Get()->SlayOwnerRound, first->Get()->SlayOwnerRound);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            nodeWarden.SlayInFlight.erase(vslotId);
        });
    }

    CUSTOM_UNIT_TEST(TestNotReadySlayRetryMakesInsuranceTimerStale) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const TActorId nodeWardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 nodeId = 1;
        const ui32 pdiskId = 2005;
        const ui32 vdiskSlotId = 8;
        const NStorage::TNodeWarden::TVSlotId vslotId(nodeId, pdiskId, vdiskSlotId);
        const TVDiskID vdiskId(100505, 13, 0, 0, 0);
        const TActorId pdiskActor = runtime.AllocateEdgeActor(nodeId);
        const TActorId probeActor = runtime.AllocateEdgeActor(nodeId);
        runtime.RegisterService(MakeBlobStoragePDiskID(nodeId, pdiskId), pdiskActor);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            auto [it, inserted] = nodeWarden.SlayInFlight.emplace(vslotId,
                NStorage::TNodeWarden::TSlayInFlight{vdiskId, NStorage::TNodeWarden::ESlayAction::WIPE});
            UNIT_ASSERT(inserted);
            nodeWarden.IssueSlay(vslotId, it->second);
        });

        auto first = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);
        runtime.Send(IEventHandle::New(nodeWardenId, pdiskActor,
            NActors::NewEvent<NPDisk::TEvSlayResult>(NKikimrProto::NOTREADY, 0, vdiskId,
                first->Get()->SlayOwnerRound, pdiskId, vdiskSlotId, "PDisk is initializing")), nodeId);

        auto retry = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);
        UNIT_ASSERT_UNEQUAL(retry->Get()->SlayOwnerRound, first->Get()->SlayOwnerRound);

        runtime.Schedule(TDuration::Seconds(5),
            IEventHandle::New(probeActor, nodeWardenId, NActors::NewEvent<TEvents::TEvWakeup>()), nullptr, nodeId);
        auto next = runtime.WaitForEdgeActorEvent({pdiskActor, probeActor});
        UNIT_ASSERT_VALUES_EQUAL(next->GetTypeRewrite(), TEvents::TEvWakeup::EventType);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            const auto it = nodeWarden.SlayInFlight.find(vslotId);
            UNIT_ASSERT(it != nodeWarden.SlayInFlight.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second.Round, retry->Get()->SlayOwnerRound);
            nodeWarden.SlayInFlight.erase(it);
        });
    }

    CUSTOM_UNIT_TEST(TestSlayRetryKeepsOperationIdentity) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const TActorId nodeWardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 nodeId = 1;
        const ui32 pdiskId = 2001;
        const ui32 vdiskSlotId = 3;
        const TActorId pdiskActor = runtime.AllocateEdgeActor(nodeId);
        runtime.RegisterService(MakeBlobStoragePDiskID(nodeId, pdiskId), pdiskActor);

        const TVDiskID initialVDiskId(100500, 7, 0, 0, 0);
        const TVDiskID destroyVDiskId(100500, 8, 0, 0, 0);
        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            NStorage::TNodeWarden::TVDiskRecord record;
            SetSlayTestVDisk(record, nodeId, pdiskId, vdiskSlotId, initialVDiskId);
            nodeWarden.Slay(record, NStorage::TNodeWarden::ESlayAction::WIPE);

            SetSlayTestVDisk(record, nodeId, pdiskId, vdiskSlotId, destroyVDiskId);
            nodeWarden.Slay(record, NStorage::TNodeWarden::ESlayAction::DESTROY);

            const auto it = nodeWarden.SlayInFlight.find({nodeId, pdiskId, vdiskSlotId});
            UNIT_ASSERT(it != nodeWarden.SlayInFlight.end());
            UNIT_ASSERT(it->second.Action == NStorage::TNodeWarden::ESlayAction::DESTROY);
            UNIT_ASSERT_VALUES_EQUAL(it->second.VDiskId, destroyVDiskId);
        });

        auto first = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->VDiskId, initialVDiskId);

        auto retry = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->VDiskId, destroyVDiskId);
        UNIT_ASSERT_UNEQUAL(retry->Get()->SlayOwnerRound, first->Get()->SlayOwnerRound);
    }

    CUSTOM_UNIT_TEST(TestPDiskRestartWaitsForConcreteDDisksAndCoalescesChanges) {
        using TWarden = NStorage::TNodeWarden;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto wardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 pdiskId = 2090;
        const auto pdiskActor = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdiskActor);
        const auto first = runtime.AllocateEdgeActor(1);
        const auto second = runtime.AllocateEdgeActor(1);
        const TWarden::TVSlotId slot(1, pdiskId, 1);
        ui32 permissions = 0;
        runtime.FilterEnqueue = [&](ui32, std::unique_ptr<IEventHandle>& ev, ISchedulerCookie*, TInstant) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvAskWardenRestartPDiskResult::EventType) {
                ++permissions;
            }
            return true;
        };
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *dynamic_cast<TWarden*>(actor);
            auto& pdisk = NStorage::TNodeWardenTestPeer::AddPDisk(warden, pdiskId);
            pdisk.SetNodeID(1);
            pdisk.SetPDiskID(pdiskId);
            pdisk.SetPath("/tmp/scripted-restart-device");
            pdisk.SetPDiskGuid(123);
            warden.DDiskActors.emplace(first, slot);
            warden.DDiskActors.emplace(second, TWarden::TVSlotId(1, pdiskId, 2));
            warden.VDiskIdByActor.emplace(first, slot);
            warden.VDiskIdByActor.emplace(second, TWarden::TVSlotId(1, pdiskId, 2));
            auto& record = warden.LocalVDisks[slot];
            SetSlayTestVDisk(record, 1, pdiskId, 1, TVDiskID(100590, 1, 0, 0, 0));
            record.RuntimeData.emplace();
            record.RuntimeData->GroupInfo = MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::ErasureNone);
            record.RuntimeData->ActorId = first;
            record.RuntimeData->DDisk = true;
            warden.DoRestartLocalPDisk(pdisk);
            UNIT_ASSERT(record.ShutdownPending);
            warden.PoisonLocalVDisk(record);
            UNIT_ASSERT(record.ShutdownPending);
            warden.StartLocalVDiskActor(record);
            UNIT_ASSERT(!record.RuntimeData);
            auto& restart = warden.PDiskRestartInFlight.at(pdiskId);
            UNIT_ASSERT_VALUES_EQUAL(restart.WaitingFor.size(), 2);
            UNIT_ASSERT(restart.Phase == TWarden::TPDiskRestart::EPhase::WaitingForDDisks);
            auto incoming = pdisk;
            incoming.MutablePDiskConfig()->SetExpectedSlotCount(42);
            warden.DoRestartLocalPDisk(incoming);
            warden.OnPDiskRestartFinished(pdiskId, NKikimrProto::OK);
            UNIT_ASSERT(restart.Phase == TWarden::TPDiskRestart::EPhase::WaitingForDDisks);
            UNIT_ASSERT_VALUES_EQUAL(restart.WaitingFor.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(permissions, 0);
            UNIT_ASSERT(!restart.RequiresAnotherRestart);
            // Deleted slots still fence PDisk restart; the second was already stopping.
            warden.LocalVDisks.erase(slot);
        });
        runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(first, false);
        runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(second, false);
        runtime.Send(IEventHandle::New(wardenId, first, NActors::NewEvent<TEvents::TEvGone>()), 1);
        bool firstGone = false;
        runtime.Sim([&] {
            runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
                auto& warden = *dynamic_cast<TWarden*>(actor);
                firstGone = !warden.DDiskActors.contains(first);
            });
            return !firstGone;
        });
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *dynamic_cast<TWarden*>(actor);
            UNIT_ASSERT_VALUES_EQUAL(warden.PDiskRestartInFlight.at(pdiskId).WaitingFor.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(permissions, 0);
        });
        runtime.Send(IEventHandle::New(wardenId, first, NActors::NewEvent<TEvents::TEvGone>()), 1);
        runtime.Send(IEventHandle::New(wardenId, second, NActors::NewEvent<TEvents::TEvGone>()), 1);
        auto forwarded = runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(pdiskActor, false);
        UNIT_ASSERT_VALUES_EQUAL(forwarded->Get()->Config->ExpectedSlotCount, 42);
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *dynamic_cast<TWarden*>(actor);
            auto& restart = warden.PDiskRestartInFlight.at(pdiskId);
            UNIT_ASSERT(restart.Phase == TWarden::TPDiskRestart::EPhase::RestartSent);
            UNIT_ASSERT(restart.WaitingFor.empty());
            auto& recreated = warden.LocalVDisks[slot];
            SetSlayTestVDisk(recreated, 1, pdiskId, 1, TVDiskID(100590, 1, 0, 0, 0));
            warden.StartLocalVDiskActor(recreated);
            UNIT_ASSERT(!recreated.RuntimeData);
            UNIT_ASSERT_VALUES_EQUAL(permissions, 1);
            auto incoming = NStorage::TNodeWardenTestPeer::GetPDisk(warden, pdiskId);
            incoming.MutablePDiskConfig()->SetExpectedSlotCount(43);
            warden.DoRestartLocalPDisk(incoming);
            UNIT_ASSERT(restart.RequiresAnotherRestart);
            warden.OnPDiskRestartFinished(pdiskId, NKikimrProto::OK);
            UNIT_ASSERT(!recreated.RuntimeData);
        });
        auto next = runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(pdiskActor, false);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Config->ExpectedSlotCount, 43);
        UNIT_ASSERT_VALUES_EQUAL(permissions, 2);
        runtime.Send(IEventHandle::New(wardenId, second, NActors::NewEvent<TEvents::TEvGone>()), 1);
        const auto barrier = runtime.AllocateEdgeActor(1);
        runtime.Send(IEventHandle::New(barrier, {}, NActors::NewEvent<TEvents::TEvWakeup>()), 1);
        runtime.WaitForEdgeActorEvent<TEvents::TEvWakeup>(barrier, false);
        UNIT_ASSERT_VALUES_EQUAL(permissions, 2);
        runtime.FilterEnqueue = {};
    }

    CUSTOM_UNIT_TEST(TestPDiskRestartImmediateHandoffAndRemovalCancelsDrain) {
        using TWarden = NStorage::TNodeWarden;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto wardenId = SetupNodeWardenForSlayTest(runtime);
        for (const bool hasDDisk : {false, true}) {
            const ui32 pdiskId = 2091 + hasDDisk;
            const auto pdiskActor = runtime.AllocateEdgeActor(1);
            const auto ddisk = runtime.AllocateEdgeActor(1);
            runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdiskActor);
            runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
                auto& warden = *dynamic_cast<TWarden*>(actor);
                auto& pdisk = NStorage::TNodeWardenTestPeer::AddPDisk(warden, pdiskId);
                pdisk.SetNodeID(1);
                pdisk.SetPDiskID(pdiskId);
                pdisk.SetPath(TStringBuilder() << "/tmp/scripted-pdisk-" << pdiskId);
                pdisk.SetPDiskGuid(pdiskId);
                NStorage::TNodeWardenTestPeer::TrackPath(warden, pdiskId);
                if (hasDDisk) {
                    warden.DDiskActors.emplace(ddisk, TWarden::TVSlotId(1, pdiskId, 1));
                }
                warden.DoRestartLocalPDisk(pdisk);
                const auto& restart = warden.PDiskRestartInFlight.at(pdiskId);
                UNIT_ASSERT(restart.Phase == (hasDDisk ? TWarden::TPDiskRestart::EPhase::WaitingForDDisks
                    : TWarden::TPDiskRestart::EPhase::RestartSent));
                if (hasDDisk) {
                    warden.DestroyLocalPDisk(pdiskId);
                    UNIT_ASSERT(!warden.PDiskRestartInFlight.contains(pdiskId));
                }
            });
            if (hasDDisk) {
                runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(ddisk, false);
                runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(pdiskActor, false);
                runtime.Send(IEventHandle::New(wardenId, ddisk, NActors::NewEvent<TEvents::TEvGone>()), 1);
            } else {
                runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(pdiskActor, false);
            }
        }
    }

    CUSTOM_UNIT_TEST(TestRestartDrainReminderGenerationAndPhaseGates) {
        using TWarden = NStorage::TNodeWarden;
        using TReminder = NStorage::TNodeWardenTestPeer::TRestartDrainReminder;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto wardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 pdiskId = 2094;
        const auto pdiskActor = runtime.AllocateEdgeActor(1);
        const auto ddisk = runtime.AllocateEdgeActor(1);
        const auto clockEdge = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStoragePDiskID(1, pdiskId), pdiskActor);
        std::vector<std::pair<ui64, TInstant>> reminders;
        ui32 permissions = 0;
        runtime.FilterEnqueue = [&](ui32, std::unique_ptr<IEventHandle>& ev, ISchedulerCookie*, TInstant at) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvAskWardenRestartPDiskResult::EventType) {
                ++permissions;
            }
            if (ev->GetTypeRewrite() == TReminder::EventType && at > runtime.GetClock()) {
                reminders.emplace_back(ev->Get<TReminder>()->Generation, at);
                return false;
            }
            return true;
        };
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *static_cast<TWarden*>(actor);
            auto& pdisk = NStorage::TNodeWardenTestPeer::AddPDisk(warden, pdiskId);
            pdisk.SetNodeID(1);
            pdisk.SetPDiskID(pdiskId);
            pdisk.SetPath("/tmp/reminder-pdisk");
            pdisk.SetPDiskGuid(123);
            NStorage::TNodeWardenTestPeer::TrackPath(warden, pdiskId);
            warden.DDiskActors.emplace(ddisk, TWarden::TVSlotId(1, pdiskId, 1));
            warden.DoRestartLocalPDisk(pdisk);
        });
        runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(ddisk, false);
        UNIT_ASSERT_VALUES_EQUAL(reminders.size(), 1);
        const auto generation = reminders.front().first;
        for (ui32 count = 1; count <= 2; ++count) {
            const auto due = reminders.back().second;
            runtime.Schedule(due, IEventHandle::New(clockEdge, {}, NActors::NewEvent<TEvents::TEvWakeup>()), nullptr, 1);
            runtime.WaitForEdgeActorEvent<TEvents::TEvWakeup>(clockEdge, false);
            runtime.Send(IEventHandle::New(wardenId, {}, NActors::NewEvent<TReminder>(pdiskId, generation)), 1);
            runtime.Send(IEventHandle::New(clockEdge, {}, NActors::NewEvent<TEvents::TEvWakeup>()), 1);
            runtime.WaitForEdgeActorEvent<TEvents::TEvWakeup>(clockEdge, false);
            UNIT_ASSERT_VALUES_EQUAL(reminders.size(), count + 1);
            UNIT_ASSERT_VALUES_EQUAL(reminders.back().first, generation);
            UNIT_ASSERT_VALUES_EQUAL(reminders.back().second, due + TDuration::Seconds(30));
        }
        runtime.Send(IEventHandle::New(wardenId, ddisk, NActors::NewEvent<TEvents::TEvGone>()), 1);
        runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(pdiskActor, false);
        auto deliverStale = [&] {
            runtime.Send(IEventHandle::New(wardenId, {}, NActors::NewEvent<TReminder>(pdiskId, generation)), 1);
            runtime.Send(IEventHandle::New(clockEdge, {}, NActors::NewEvent<TEvents::TEvWakeup>()), 1);
            runtime.WaitForEdgeActorEvent<TEvents::TEvWakeup>(clockEdge, false);
        };
        deliverStale();
        UNIT_ASSERT_VALUES_EQUAL(reminders.size(), 3);
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *static_cast<TWarden*>(actor);
            warden.OnPDiskRestartFinished(pdiskId, NKikimrProto::OK);
            warden.DDiskActors.emplace(ddisk, TWarden::TVSlotId(1, pdiskId, 1));
            auto incoming = NStorage::TNodeWardenTestPeer::GetPDisk(warden, pdiskId);
            warden.DoRestartLocalPDisk(incoming);
        });
        runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(ddisk, false);
        UNIT_ASSERT_VALUES_EQUAL(reminders.size(), 4);
        UNIT_ASSERT_UNEQUAL(reminders.back().first, generation);
        deliverStale();
        UNIT_ASSERT_VALUES_EQUAL(reminders.size(), 4);
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            static_cast<TWarden*>(actor)->DestroyLocalPDisk(pdiskId);
        });
        runtime.WaitForEdgeActorEvent<TEvents::TEvPoison>(pdiskActor, false);
        runtime.Send(IEventHandle::New(wardenId, ddisk, NActors::NewEvent<TEvents::TEvGone>()), 1);
        runtime.Send(IEventHandle::New(wardenId, {}, NActors::NewEvent<TReminder>(pdiskId, reminders.back().first)), 1);
        deliverStale();
        UNIT_ASSERT_VALUES_EQUAL(reminders.size(), 4);
        bool restartExists = true;
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            restartExists = static_cast<TWarden*>(actor)->PDiskRestartInFlight.contains(pdiskId);
        });
        UNIT_ASSERT(!restartExists);
        UNIT_ASSERT_VALUES_EQUAL(permissions, 1);
        runtime.FilterEnqueue = {};
    }

    CUSTOM_UNIT_TEST(TestGoneFromOldIncarnationDoesNotClearReplacementShutdown) {
        using TWarden = NStorage::TNodeWarden;
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const auto wardenId = SetupNodeWardenForSlayTest(runtime);
        const auto oldActor = runtime.AllocateEdgeActor(1);
        const auto replacement = runtime.AllocateEdgeActor(1);
        const TWarden::TVSlotId slot(1, 2093, 1);
        runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
            auto& warden = *dynamic_cast<TWarden*>(actor);
            warden.DDiskActors.emplace(oldActor, slot);
            warden.VDiskIdByActor.emplace(oldActor, slot);
            auto& record = warden.LocalVDisks[slot];
            record.ShutdownPending = true;
            record.ShutdownActorId = replacement;
        });
        runtime.Send(IEventHandle::New(wardenId, oldActor, NActors::NewEvent<TEvents::TEvGone>()), 1);
        bool removed = false;
        runtime.Sim([&] {
            runtime.WrapInActorContext(wardenId, [&](IActor* actor) {
                auto& warden = *dynamic_cast<TWarden*>(actor);
                removed = !warden.VDiskIdByActor.contains(oldActor);
                UNIT_ASSERT(warden.LocalVDisks.at(slot).ShutdownPending);
                UNIT_ASSERT_VALUES_EQUAL(warden.LocalVDisks.at(slot).ShutdownActorId, replacement);
            });
            return !removed;
        });
    }

    CUSTOM_UNIT_TEST(TestSlayIsReplayedAfterPDiskRestartWithoutLocalVDisk) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const TActorId nodeWardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 nodeId = 1;
        const ui32 pdiskId = 2002;
        const ui32 vdiskSlotId = 4;
        const TActorId pdiskActor = runtime.AllocateEdgeActor(nodeId);
        runtime.RegisterService(MakeBlobStoragePDiskID(nodeId, pdiskId), pdiskActor);

        const TVDiskID vdiskId(100501, 9, 0, 0, 0);
        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            NStorage::TNodeWarden::TVDiskRecord record;
            SetSlayTestVDisk(record, nodeId, pdiskId, vdiskSlotId, vdiskId);
            nodeWarden.Slay(record, NStorage::TNodeWarden::ESlayAction::DESTROY);
        });

        auto first = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            nodeWarden.PDiskRestartInFlight[pdiskId].Phase = NStorage::TNodeWarden::TPDiskRestart::EPhase::RestartSent;
            nodeWarden.OnPDiskRestartFinished(pdiskId, NKikimrProto::OK);
        });

        auto replay = runtime.WaitForEdgeActorEvent<NPDisk::TEvSlay>(pdiskActor, false);
        UNIT_ASSERT_VALUES_EQUAL(replay->Get()->VDiskId, vdiskId);
        UNIT_ASSERT_UNEQUAL(replay->Get()->SlayOwnerRound, first->Get()->SlayOwnerRound);
    }

    CUSTOM_UNIT_TEST(TestVDiskWithSlayInFlightIsNotStartedAfterFailedPDiskRestart) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const TActorId nodeWardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 nodeId = 1;
        const ui32 pdiskId = 2006;
        const ui32 vdiskSlotId = 9;
        const NStorage::TNodeWarden::TVSlotId vslotId(nodeId, pdiskId, vdiskSlotId);
        const TVDiskID vdiskId(100506, 14, 0, 0, 0);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            auto& record = nodeWarden.LocalVDisks[vslotId];
            SetSlayTestVDisk(record, nodeId, pdiskId, vdiskSlotId, vdiskId);
            nodeWarden.SlayInFlight.emplace(vslotId,
                NStorage::TNodeWarden::TSlayInFlight{vdiskId, NStorage::TNodeWarden::ESlayAction::WIPE});
            nodeWarden.PDiskRestartInFlight[pdiskId].Phase = NStorage::TNodeWarden::TPDiskRestart::EPhase::RestartSent;

            nodeWarden.OnPDiskRestartFinished(pdiskId, NKikimrProto::ERROR);

            UNIT_ASSERT(!record.RuntimeData);
            UNIT_ASSERT(nodeWarden.SlayInFlight.contains(vslotId));
            UNIT_ASSERT(!nodeWarden.PDiskRestartInFlight.contains(pdiskId));
        });
    }

    CUSTOM_UNIT_TEST(TestSlayCompletesWhenPDiskIsAlreadyMissing) {
        TTestActorSystem runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>());
        const TActorId nodeWardenId = SetupNodeWardenForSlayTest(runtime);
        const ui32 nodeId = 1;
        const ui32 pdiskId = 2003;
        const ui32 destroyVDiskSlotId = 5;
        const ui32 wipeVDiskSlotId = 6;
        const TVDiskID destroyVDiskId(100502, 10, 0, 0, 0);
        const TVDiskID wipeVDiskId(100503, 11, 0, 0, 0);
        const NStorage::TNodeWarden::TVSlotId destroyVSlotId(nodeId, pdiskId, destroyVDiskSlotId);
        const NStorage::TNodeWarden::TVSlotId wipeVSlotId(nodeId, pdiskId, wipeVDiskSlotId);

        NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk destroyVDisk;
        auto *location = destroyVDisk.MutableVDiskLocation();
        location->SetNodeID(nodeId);
        location->SetPDiskID(pdiskId);
        location->SetVDiskSlotID(destroyVDiskSlotId);
        VDiskIDFromVDiskID(destroyVDiskId, destroyVDisk.MutableVDiskID());
        destroyVDisk.SetEntityStatus(NKikimrBlobStorage::EEntityStatus::DESTROY);

        NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk wipeVDisk;
        location = wipeVDisk.MutableVDiskLocation();
        location->SetNodeID(nodeId);
        location->SetPDiskID(pdiskId);
        location->SetVDiskSlotID(wipeVDiskSlotId);
        VDiskIDFromVDiskID(wipeVDiskId, wipeVDisk.MutableVDiskID());
        wipeVDisk.SetDoWipe(true);

        runtime.WrapInActorContext(nodeWardenId, [&](IActor *actor) {
            auto& nodeWarden = *dynamic_cast<NStorage::TNodeWarden*>(actor);
            nodeWarden.ApplyLocalVDiskInfo(destroyVDisk);
            UNIT_ASSERT(!nodeWarden.LocalVDisks.contains(destroyVSlotId));
            UNIT_ASSERT(!nodeWarden.SlayInFlight.contains(destroyVSlotId));

            nodeWarden.LocalVDisks[wipeVSlotId].UnderlyingPDiskDestroyed = true;
            nodeWarden.ApplyLocalVDiskInfo(wipeVDisk);
            UNIT_ASSERT(nodeWarden.LocalVDisks.contains(wipeVSlotId));
            UNIT_ASSERT(!nodeWarden.SlayInFlight.contains(wipeVSlotId));
            UNIT_ASSERT(!nodeWarden.LocalVDisks.at(wipeVSlotId).UnderlyingPDiskDestroyed);
        });
    }

    void UpdateInferPDiskSlotCountSettings(TTestBasicRuntime& runtime, TActorId realNodeWarden,
            ui64 unitSize, ui32 maxSlots, bool preferInferredSettings) {
        auto request = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        auto& record = request->Record;
        auto* blobStorageConfig = record.MutableConfig()->MutableBlobStorageConfig();
        auto* inferSettings = blobStorageConfig->MutableInferPDiskSlotCountSettings();
        auto* inferRotSettings = inferSettings->MutableRot();

        inferRotSettings->SetUnitSize(unitSize);
        inferRotSettings->SetMaxSlots(maxSlots);
        inferRotSettings->SetPreferInferredSettingsOverExplicit(preferInferredSettings);

        TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::New(realNodeWarden, sender, request.release()));

        auto response = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender);
        Y_UNUSED(response);
    }

    void UpdateInferPDiskSlotCountFromSlotSizeSettings(TTestBasicRuntime& runtime, TActorId realNodeWarden,
            ui64 slotSize, ui32 maxSlots, bool preferInferredSettings = false) {
        auto request = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        auto& record = request->Record;
        auto* blobStorageConfig = record.MutableConfig()->MutableBlobStorageConfig();
        auto* inferSettings = blobStorageConfig->MutableInferPDiskSlotCountSettings();
        auto* inferRotSettings = inferSettings->MutableRot();

        inferRotSettings->SetSlotSize(slotSize);
        inferRotSettings->SetMaxSlots(maxSlots);
        inferRotSettings->SetPreferInferredSettingsOverExplicit(preferInferredSettings);

        TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::New(realNodeWarden, sender, request.release()));

        auto response = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender);
        Y_UNUSED(response);
    }

    CUSTOM_UNIT_TEST(TestInferPDiskSlotCountSettingsSlotSizeValidation) {
        NKikimrBlobStorage::TInferPDiskSlotCountSettings settings;
        settings.MutableRot()->SetSlotSize(600ull << 30);
        auto error = ValidateInferPDiskSlotCountSettings(
            settings, "BlobStorageConfig->InferPDiskSlotCountSettings");
        UNIT_ASSERT(error);
        UNIT_ASSERT_C(error->Contains("MaxSlots is mandatory with SlotSize or UnitSize"), *error);

        settings.MutableRot()->SetMaxSlots(16);
        UNIT_ASSERT(!ValidateInferPDiskSlotCountSettings(
            settings, "BlobStorageConfig->InferPDiskSlotCountSettings"));

        settings.MutableRot()->SetUnitSize(100_GB);
        error = ValidateInferPDiskSlotCountSettings(
            settings, "BlobStorageConfig->InferPDiskSlotCountSettings");
        UNIT_ASSERT(error);
        UNIT_ASSERT_C(error->Contains("SlotSize is mutually exclusive with UnitSize"), *error);
    }

    CUSTOM_UNIT_TEST(TestInferPDiskSlotCountExplicitConfig) {
        TTestBasicRuntime runtime(1, false);
        TActorId realNodeWarden = SetupNodeWardenOnly(runtime);
        UpdateInferPDiskSlotCountSettings(runtime, realNodeWarden,
            100_GB, 16, false);

        const ui32 nodeId = runtime.GetNodeId(0);
        const ui32 pdiskId = 1001;
        const TString pdiskPath = "SectorMap:TestInferPDiskSlotCountExplicitConfig:2400";

        TActorId fakeNodeWarden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        VERBOSE_COUT("- Test case 1 - create PDisk");
        NKikimrBlobStorage::TPDiskConfig pdiskConfig;
        pdiskConfig.SetExpectedSlotCount(13);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 13, 0u);

        VERBOSE_COUT("- Test case 2 - enable PreferInferredSettingsOverExplicit");
        UpdateInferPDiskSlotCountSettings(runtime, realNodeWarden,
            100_GB, 16, true);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 12, 2u);

        VERBOSE_COUT("- Test case 3 - update InferPDiskSlotCountSettings");
        UpdateInferPDiskSlotCountSettings(runtime, realNodeWarden,
            50_GB, 9, true);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 6, 8u);

        VERBOSE_COUT("- Test case 4 - remove InferPDiskSlotCountSettings");
        auto request = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        {
            auto& record = request->Record;
            record.MutableConfig()->MutableBlobStorageConfig();
            TActorId sender = runtime.AllocateEdgeActor();
            runtime.Send(IEventHandle::New(realNodeWarden, sender, request.release()));
            runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender);
        }
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 13, 0u);
    }

    CUSTOM_UNIT_TEST(TestInferPDiskSlotCountFromSlotSizeWithRealNodeWarden) {
        TTestBasicRuntime runtime(1, false);
        TActorId realNodeWarden = SetupNodeWardenOnly(runtime);
        const ui64 expectedSlotSize = 600ull << 30;
        UpdateInferPDiskSlotCountFromSlotSizeSettings(runtime, realNodeWarden, expectedSlotSize, 64);

        const ui32 nodeId = runtime.GetNodeId(0);
        const ui32 pdiskId = 1006;
        const TString pdiskPath = "SectorMap:TestInferPDiskSlotCountFromSlotSizeWithRealNodeWarden:2400";

        TActorId fakeNodeWarden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        NKikimrBlobStorage::TPDiskConfig pdiskConfig;
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 4, 0u, expectedSlotSize);

        const ui64 updatedExpectedSlotSize = 800ull << 30;
        UpdateInferPDiskSlotCountFromSlotSizeSettings(runtime, realNodeWarden, updatedExpectedSlotSize, 64);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 3, 0u, updatedExpectedSlotSize);

        UpdateInferPDiskSlotCountFromSlotSizeSettings(runtime, realNodeWarden, updatedExpectedSlotSize, 2);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 2, 0u, updatedExpectedSlotSize);

        pdiskConfig.SetExpectedSlotCount(17);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 17, 0u);

        UpdateInferPDiskSlotCountFromSlotSizeSettings(runtime, realNodeWarden, updatedExpectedSlotSize, 64, true);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 3, 0u, updatedExpectedSlotSize);
    }

    CUSTOM_UNIT_TEST(TestExpectedSlotSizeCalculatesSlotCount) {
        TTestBasicRuntime runtime(1, false);
        TActorId realNodeWarden = SetupNodeWardenOnly(runtime);

        const ui32 nodeId = runtime.GetNodeId(0);
        const ui32 pdiskId = 1003;
        const TString pdiskPath = "SectorMap:TestExpectedSlotSizeCalculatesSlotCount:2400";
        const ui64 expectedSlotSize = 600ull << 30;

        TActorId fakeNodeWarden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        NKikimrBlobStorage::TPDiskConfig pdiskConfig;
        pdiskConfig.SetExpectedSlotSize(expectedSlotSize);
        pdiskConfig.SetMaxSlots(8);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 4, 0u, expectedSlotSize);

        const ui64 updatedExpectedSlotSize = 800ull << 30;
        pdiskConfig.SetExpectedSlotSize(updatedExpectedSlotSize);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 3, 0u, updatedExpectedSlotSize);

        const ui64 smallExpectedSlotSize = 1ull << 30;
        pdiskConfig.SetExpectedSlotSize(smallExpectedSlotSize);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 8u, 0u, smallExpectedSlotSize);
    }

    CUSTOM_UNIT_TEST(TestExpectedSlotSettingsTransitions) {
        TTestBasicRuntime runtime(1, false);
        TActorId realNodeWarden = SetupNodeWardenOnly(runtime);

        const ui32 nodeId = runtime.GetNodeId(0);
        const ui32 pdiskId = 1004;
        const TString pdiskPath = "SectorMap:TestExpectedSlotSettingsTransitions:2400";
        const ui64 expectedSlotSize = 600ull << 30;

        TActorId fakeNodeWarden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        NKikimrBlobStorage::TPDiskConfig pdiskConfig;
        pdiskConfig.SetExpectedSlotCount(7);
        pdiskConfig.SetSlotSizeInUnits(2);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 7, 2u);

        pdiskConfig.ClearExpectedSlotCount();
        pdiskConfig.ClearSlotSizeInUnits();
        pdiskConfig.SetExpectedSlotSize(expectedSlotSize);
        pdiskConfig.SetMaxSlots(8);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 4, 0u, expectedSlotSize);

        pdiskConfig.ClearExpectedSlotSize();
        pdiskConfig.ClearMaxSlots();
        pdiskConfig.SetExpectedSlotCount(9);
        pdiskConfig.SetSlotSizeInUnits(3);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 9, 3u);
    }

    CUSTOM_UNIT_TEST(TestInvalidExpectedSlotSettingsDoNotCrashNodeWarden) {
        TTestBasicRuntime runtime(1, false);
        TActorId realNodeWarden = SetupNodeWardenOnly(runtime);

        const ui32 nodeId = runtime.GetNodeId(0);
        const ui32 pdiskId = 1005;
        const TString pdiskPath = "SectorMap:TestInvalidExpectedSlotSettingsDoNotCrashNodeWarden:2400";
        const ui64 expectedSlotSize = 600ull << 30;

        TActorId fakeNodeWarden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        NKikimrBlobStorage::TPDiskConfig pdiskConfig;
        pdiskConfig.SetExpectedSlotCount(17);
        pdiskConfig.SetSlotSizeInUnits(7);
        pdiskConfig.SetExpectedSlotSize(expectedSlotSize);
        pdiskConfig.SetMaxSlots(8);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 4, 0u, expectedSlotSize);

        auto edge = runtime.AllocateEdgeActor();
        THttpRequestMock httpRequest;
        NMonitoring::TMonService2HttpRequest monService2HttpRequest(nullptr, &httpRequest, nullptr, nullptr, "",
            nullptr);
        runtime.Send(IEventHandle::New(realNodeWarden, edge, NActors::NewEvent<NMon::TEvHttpInfo>(monService2HttpRequest)), 0);
        auto httpInfoRes = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(edge, TDuration::Seconds(1));
        UNIT_ASSERT(httpInfoRes && httpInfoRes->Get());

        TStringStream out;
        httpInfoRes->Get()->Output(out);
        UNIT_ASSERT_C(out.Str().Contains("PDiskConfig has ExpectedSlotSize"), out.Str());
        UNIT_ASSERT_C(out.Str().Contains("ExpectedSlotCount# 17"), out.Str());
        UNIT_ASSERT_C(out.Str().Contains("SlotSizeInUnits# 7"), out.Str());
        UNIT_ASSERT_C(out.Str().Contains("ExpectedSlotSize and MaxSlots take precedence"), out.Str());

        // without MaxSlots the slot count cannot be derived from ExpectedSlotSize, so the
        // invalid setting must be ignored and the explicit slot settings kept in effect
        pdiskConfig.ClearMaxSlots();
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 17, 7u);
    }

    CUSTOM_UNIT_TEST(TestExpectedSlotSizeLargerThanDriveKeepsZeroSlotCount) {
        TTestBasicRuntime runtime(1, false);
        TActorId realNodeWarden = SetupNodeWardenOnly(runtime);

        const ui32 nodeId = runtime.GetNodeId(0);
        const ui32 pdiskId = 1007;
        const TString pdiskPath = "SectorMap:TestExpectedSlotSizeLargerThanDriveKeepsZeroSlotCount:2400";
        const ui64 expectedSlotSize = 3000ull << 30; // larger than the 2400 GB drive

        TActorId fakeNodeWarden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        NKikimrBlobStorage::TPDiskConfig pdiskConfig;
        pdiskConfig.SetExpectedSlotSize(expectedSlotSize);
        pdiskConfig.SetMaxSlots(8);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 0, 0u, expectedSlotSize);

        auto edge = runtime.AllocateEdgeActor();
        THttpRequestMock httpRequest;
        NMonitoring::TMonService2HttpRequest monService2HttpRequest(nullptr, &httpRequest, nullptr, nullptr, "",
            nullptr);
        runtime.Send(IEventHandle::New(realNodeWarden, edge, NActors::NewEvent<NMon::TEvHttpInfo>(monService2HttpRequest)), 0);
        auto httpInfoRes = runtime.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(edge, TDuration::Seconds(1));
        UNIT_ASSERT(httpInfoRes && httpInfoRes->Get());

        TStringStream out;
        httpInfoRes->Get()->Output(out);
        UNIT_ASSERT_C(out.Str().Contains("Drive is smaller than ExpectedSlotSize"), out.Str());
    }

    CUSTOM_UNIT_TEST(UseFixedVDiskSlotSizeRuntimeSwitch) {
        for (bool initiallyEnabled : {false, true}) {
            TTestBasicRuntime runtime(1, false);
            const TActorId warden = SetupNodeWardenOnly(runtime, initiallyEnabled);
            UpdateInferPDiskSlotCountSettings(runtime, warden, 100_GB, 16, false);
            const ui32 nodeId = runtime.GetNodeId(0);
            const ui32 pdiskId = 1002;
            const auto fakeNodeWarden = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
            const auto whiteboard = runtime.AllocateEdgeActor();
            runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), whiteboard);

            auto checkSettings = [&](ui32 expectedSlotCount, ui32 expectedSlotSizeInUnits,
                    std::optional<ui64> expectedSlotSize = std::nullopt) {
                CheckInferredPDiskSettings(runtime, whiteboard, fakeNodeWarden, pdiskId,
                    expectedSlotCount, expectedSlotSizeInUnits, expectedSlotSize);
            };

            NKikimrBlobStorage::TPDiskConfig config;
            CreatePDisk(runtime, 0, "SectorMap:UseFixedVDiskSlotSizeRuntimeSwitch:2400", 0, pdiskId, 0, &config, warden);
            if (initiallyEnabled) {
                checkSettings(16, 1, 100_GB);
            } else {
                checkSettings(12, 2);
            }

            auto setControl = [&](bool enabled) {
                TControlBoard::SetValue(enabled, runtime.GetAppData().Icb->PDiskControls.UseFixedVDiskSlotSize);
                runtime.SimulateSleep(TDuration::Seconds(2));
            };
            setControl(true);
            checkSettings(16, 1, 100_GB);
            UpdateInferPDiskSlotCountSettings(runtime, warden, 700_GB, 16, false);
            checkSettings(3, 1, 700_GB);
            setControl(false);
            checkSettings(3, 1);
            setControl(true);
            checkSettings(3, 1, 700_GB);
            setControl(false);
            checkSettings(3, 1);
        }
    }

    CUSTOM_UNIT_TEST(TestInferPDiskSlotCountWithRealNodeWarden) {
        TTestBasicRuntime runtime(1, false);
        TActorId realNodeWarden = SetupNodeWardenOnly(runtime);
        UpdateInferPDiskSlotCountSettings(runtime, realNodeWarden,
            100_GB, 16, false);

        const ui32 nodeId = runtime.GetNodeId(0);
        const ui32 pdiskId = 1002;
        const TString pdiskPath = "SectorMap:TestInferPDiskSlotCount:2400";

        TActorId fakeNodeWarden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), fakeNodeWarden);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        VERBOSE_COUT("- Test case 1 - create PDisk");
        NKikimrBlobStorage::TPDiskConfig pdiskConfig;
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 12, 2u);

        VERBOSE_COUT("- Test case 1a - repeat the same ApplyServiceSet request");
        auto observer = runtime.AddObserver<NPDisk::TEvChangeExpectedSlotCount>(
            [](NPDisk::TEvChangeExpectedSlotCount::TPtr&) {
                UNIT_FAIL(TStringBuilder() << "EvChangeExpectedSlotCount shouldn't be sent in this case");
            });
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 12, 2u);

        VERBOSE_COUT("- Test case 1b - change InferPDiskSlotCountSettings insignificantly");
        UpdateInferPDiskSlotCountSettings(runtime, realNodeWarden,
            100_GB, 18, false);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 12, 2u);

        observer.Remove();

        VERBOSE_COUT("- Test case 2 - update InferPDiskSlotCountSettings");
        UpdateInferPDiskSlotCountSettings(runtime, realNodeWarden,
            100_GB, 24, false);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 24, 1u);

        VERBOSE_COUT("- Test case 3 - set ExpectedSlotCount explicitly");
        pdiskConfig.SetExpectedSlotCount(17);
        CreatePDisk(runtime, 0, pdiskPath, 0, pdiskId, 0,
            &pdiskConfig, realNodeWarden);
        CheckInferredPDiskSettings(runtime, fakeWhiteboard, fakeNodeWarden,
            pdiskId, 17, 0u);
    }

    void ChangeGroupSizeInUnits(TTestBasicRuntime& runtime, TString poolName, ui32 groupId, ui32 groupSizeInUnits) {
        TActorId edge = runtime.AllocateEdgeActor();

        auto storagePool = DescribeStoragePool(runtime, poolName);
        auto request = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        auto& cmd = *request->Record.MutableRequest()->AddCommand()->MutableChangeGroupSizeInUnits();
        cmd.SetBoxId(storagePool.GetBoxId());
        cmd.SetItemConfigGeneration(storagePool.GetItemConfigGeneration());
        cmd.SetStoragePoolId(storagePool.GetStoragePoolId());
        cmd.AddGroupId(groupId);
        cmd.SetSizeInUnits(groupSizeInUnits);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.SendToPipe(MakeBSControllerID(), edge, request.release(), 0, pipeConfig);

        auto reply = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(edge);
        VERBOSE_COUT("TEvControllerConfigResponse# " << reply->ToString());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetResponse().GetSuccess(), true);
    }

    void CheckVDiskStateUpdate(TTestBasicRuntime& runtime, TActorId fakeWhiteboard, ui32 groupId,
            ui32 expectedGroupGeneration, ui32 expectedGroupSizeInUnits,
            TDuration simTimeout = TDuration::Seconds(10)) {
        TInstant deadline = runtime.GetCurrentTime() + simTimeout;
        while (true) {
            UNIT_ASSERT_LT(runtime.GetCurrentTime(), deadline);

            const auto ev = runtime.GrabEdgeEventRethrow<NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate>(fakeWhiteboard, deadline - runtime.GetCurrentTime());
            VERBOSE_COUT(" Got TEvVDiskStateUpdate# " << ev->ToString());

            NKikimrWhiteboard::TVDiskStateInfo vdiskInfo = ev->Get()->Record;
            if (vdiskInfo.GetVDiskId().GetGroupID() != groupId || !vdiskInfo.HasGroupSizeInUnits()) {
                continue;
            }

            UNIT_ASSERT_VALUES_EQUAL(vdiskInfo.GetVDiskId().GetGroupGeneration(), expectedGroupGeneration);
            UNIT_ASSERT_VALUES_EQUAL(vdiskInfo.GetGroupSizeInUnits(), expectedGroupSizeInUnits);
            break;
        }
    }

    CUSTOM_UNIT_TEST(TestEvVGenerationChangeRace) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, "", nullptr);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY, NLog::PRI_ERROR);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_PUT, NLog::PRI_ERROR);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_BLOCK, NLog::PRI_ERROR);
        runtime.SetLogPriority(NKikimrServices::BS_SKELETON, NLog::PRI_INFO);
        runtime.SetLogPriority(NKikimrServices::BS_LOCALRECOVERY, NLog::PRI_INFO);
        runtime.SetLogPriority(NKikimrServices::BS_NODE, NLog::PRI_INFO);
        runtime.SetLogPriority(NKikimrServices::BS_CONTROLLER, NLog::PRI_INFO);

        const ui32 nodeId = runtime.GetNodeId(0);
        TActorId fakeWhiteboard = runtime.AllocateEdgeActor();
        runtime.RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId), fakeWhiteboard);

        VERBOSE_COUT(" Starting test");

        TBlockEvents<TEvBlobStorage::TEvLocalRecoveryDone> block(runtime);

        const TString poolName = "testEvVGenerationChangeRace";
        CreateStoragePool(runtime, poolName, "pool-kind-1");
        ui32 groupId = GetGroupFromPool(runtime, poolName);

        CheckVDiskStateUpdate(runtime, fakeWhiteboard, groupId, 1, 0u);
        ChangeGroupSizeInUnits(runtime, poolName, groupId, 2u);
        CheckVDiskStateUpdate(runtime, fakeWhiteboard, groupId, 1, 0u);
        block.Stop().Unblock();
        CheckVDiskStateUpdate(runtime, fakeWhiteboard, groupId, 2, 2u);
    }

    class TSilentPDiskActor : public TActorBootstrapped<TSilentPDiskActor> {
    public:
        void Bootstrap() {
            Become(&TThis::StateFunc);
        }

        STFUNC(StateFunc) {
            if (ev->GetTypeRewrite() == TEvents::TSystem::Poison) {
                PassAway();
            }
        }
    };

    class TSilentPDiskSubsystem : public IPDiskSubsystem {
    public:
        void Start(const TActorContext& ctx, ui32 pdiskId, const TIntrusivePtr<TPDiskConfig>&,
                const NPDisk::TMainKey&, ui32 poolId, ui32 nodeId) override {
            const TActorId actorId = ctx.Register(new TSilentPDiskActor, TMailboxType::HTSwap, poolId);
            ctx.ActorSystem()->RegisterLocalService(MakeBlobStoragePDiskID(nodeId, pdiskId), actorId);
        }
    };

    struct TDDiskLifecycleTestSetup {
        static constexpr ui32 NodeId = 1;
        static constexpr ui32 PDiskId = 1;
        static constexpr ui32 VDiskSlotId = 1;

        TTempDir TempDir;
        std::shared_ptr<NPDisk::IIoContextFactory> IoFactory = std::make_shared<NPDisk::TIoContextFactoryOSS>();
        TTestActorSystem Runtime;
        const ui32 GroupId;
        const TVDiskID VDiskId;
        const TActorId DDiskServiceId;
        TActorId NodeWardenId;

        TDDiskLifecycleTestSetup(bool native = false, bool useUring = true,
                std::optional<NYdb::NBS::NProto::TPBufferConfig> pbufferConfig = std::nullopt)
            : Runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>())
            , GroupId(TGroupID(EGroupConfigurationType::Dynamic, 1, 1).GetRaw())
            , VDiskId(GroupId, 1, 0, 0, 0)
            , DDiskServiceId(MakeBlobStorageDDiskId(NodeId, PDiskId, VDiskSlotId))
        {
            if (native) {
                TFile file(TempDir() + "/pdisk.dat", CreateAlways | RdWr);
                file.Resize(ui64{16} << 30);
                file.Close();
                TFormatOptions options;
                options.EnableSmallDiskOptimization = true;
                FormatPDisk(TempDir() + "/pdisk.dat", ui64{16} << 30, 4096, 16 << 20,
                    12345, 1, 2, 3, NPDisk::YdbDefaultPDiskSequence, "requested restart", options);
            }
            Runtime.SetupNodeSubSystems = [native](ui32, TActorSystemSetup* setup) {
                if (native) {
                    setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
                } else {
                    setup->RegisterSubSystem<IPDiskSubsystem>(std::make_unique<TSilentPDiskSubsystem>());
                }
            };
            Runtime.Start();

            auto& appData = *Runtime.GetNode(NodeId)->AppData;
            appData.IoContextFactory = IoFactory.get();
            appData.DomainsInfo->AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("dom", 1).Release());
            appData.DynamicNameserviceConfig = new TDynamicNameserviceConfig();
            appData.DynamicNameserviceConfig->MaxStaticNodeId = NodeId;

            TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig(
                new TNodeWardenConfig());
            nodeWardenConfig->DDiskConfig.emplace();
            nodeWardenConfig->DDiskConfig->SetForcePDiskFallback(!native || !useUring);
            if (pbufferConfig) {
                nodeWardenConfig->PBufferConfig = std::move(pbufferConfig);
            }
            if (native) {
                nodeWardenConfig->DDiskConfig->SetEnableChecksums(false);
                if (!nodeWardenConfig->PBufferConfig) {
                    nodeWardenConfig->PBufferConfig.emplace();
                }
                nodeWardenConfig->PBufferConfig->SetEnableWritesBatching(false);
                nodeWardenConfig->PBufferConfig->SetMaxInMemoryCache(0);
                nodeWardenConfig->FeatureFlags->SetEnableSmallDiskOptimization(true);
                nodeWardenConfig->PDiskKey = {.Keys = {NPDisk::YdbDefaultPDiskSequence}, .IsInitialized = true};
            }

            auto* serviceSet = nodeWardenConfig->BlobStorageConfig->MutableServiceSet();
            auto* pdisk = serviceSet->AddPDisks();
            pdisk->SetNodeID(NodeId);
            pdisk->SetPDiskID(PDiskId);
            pdisk->SetPath(native ? TempDir() + "/pdisk.dat" : "silent-pdisk");
            pdisk->SetPDiskGuid(12345);
            pdisk->SetPDiskCategory(TPDiskCategory(NPDisk::DEVICE_TYPE_NVME, 0).GetRaw());

            auto* group = serviceSet->AddGroups();
            FillGroup(group, VDiskId.GroupGeneration);

            if (!native) { FillDDisk(serviceSet->AddVDisks()); }

            NodeWardenId = Runtime.Register(CreateBSNodeWarden(nodeWardenConfig.Release()), NodeId);
            Runtime.RegisterService(MakeBlobStorageNodeWardenID(NodeId), NodeWardenId);
            UNIT_ASSERT(Runtime.WrapInActorContext(NodeWardenId, [](IActor* actor) {
                dynamic_cast<NStorage::TNodeWarden*>(actor)->Bootstrap();
            }));
            if (!native) { UNIT_ASSERT(LookupDDiskActor()); }
        }

        ~TDDiskLifecycleTestSetup() {
            Runtime.Stop();
        }

        void FillGroup(NKikimrBlobStorage::TGroupInfo* group, ui32 generation) const {
            group->SetGroupID(GroupId);
            group->SetGroupGeneration(generation);
            group->SetErasureSpecies(TBlobStorageGroupType::ErasureNone);
            group->SetStoragePoolName("ddisk-pool");
            group->SetDDisk(true);
            auto* location = group->AddRings()->AddFailDomains()->AddVDiskLocations();
            FillLocation(location);
        }

        void FillLocation(NKikimrBlobStorage::TVDiskLocation* location) const {
            location->SetNodeID(NodeId);
            location->SetPDiskID(PDiskId);
            location->SetVDiskSlotID(VDiskSlotId);
            location->SetPDiskGuid(12345);
        }

        void FillDDisk(NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk* vdisk) const {
            VDiskIDFromVDiskID(VDiskId, vdisk->MutableVDiskID());
            FillLocation(vdisk->MutableVDiskLocation());
            vdisk->SetStoragePoolName("ddisk-pool");
        }

        TActorId LookupDDiskActor() {
            return Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(DDiskServiceId);
        }

        bool IsActorAlive(const TActorId& actorId) {
            return Runtime.WrapInActorContext(actorId, [](IActor*) {});
        }

        template<typename TPredicate>
        void DispatchUntil(TPredicate&& predicate, TStringBuf description) {
            ui32 eventsProcessed = 0;
            Runtime.Sim([&] {
                return !predicate() && ++eventsProcessed <= 200;
            });
            UNIT_ASSERT_C(predicate(), description);
        }

        void DeleteDDisk() {
            UNIT_ASSERT(Runtime.WrapInActorContext(NodeWardenId, [&](IActor* actor) {
                NKikimrBlobStorage::TNodeWardenServiceSet serviceSet;
                auto* vdisk = serviceSet.AddVDisks();
                FillDDisk(vdisk);
                vdisk->SetEntityStatus(NKikimrBlobStorage::DESTROY);
                dynamic_cast<NStorage::TNodeWarden*>(actor)->ApplyServiceSet(
                    serviceSet, true, false, "test");
            }));
        }

        void RestartDDisk() {
            Runtime.Send(IEventHandle::New(NodeWardenId, {}, NActors::NewEvent<TEvBlobStorage::TEvAskRestartVDisk>(PDiskId, VDiskId)),
                NodeId);
        }

    };

#if defined(__linux__)
    struct TRequestedPDiskRestartFixture : TDDiskLifecycleTestSetup {
        using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
        TActorId Edge;
        TActorId PBService;
        std::shared_ptr<NPDisk::TUringRouter> Router;
        std::unique_ptr<TEventHandle<NPDisk::TEvYardInitResult>> RetainedInit;
        std::atomic<bool> Armed{false};
        std::atomic<ui32> Callbacks{0};
        std::atomic<ui32> Admissions{0};
        TManualEvent FirstCallback, SecondCallback, ReleaseFirst, ReleaseSecond;

        TRequestedPDiskRestartFixture(bool useUring = true)
            : TDDiskLifecycleTestSetup(true, useUring)
            , Edge(Runtime.AllocateEdgeActor(NodeId))
            , PBService(MakeBlobStoragePersistentBufferId(NodeId, PDiskId, VDiskSlotId))
        {
            NPDisk::TMainKey key{.Keys = {NPDisk::YdbDefaultPDiskSequence}, .IsInitialized = true};
            Send(MakeBlobStoragePDiskID(NodeId, PDiskId),
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, &key));
            auto started = Grab<NPDisk::TEvYardControlResult>();
            UNIT_ASSERT_VALUES_EQUAL_C(started->Get()->Status, NKikimrProto::OK, started->Get()->ErrorReason);
            Send(MakeBlobStoragePDiskID(NodeId, PDiskId),
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::GetPDiskPointer, nullptr));
            auto pointer = Grab<NPDisk::TEvYardControlResult>();
            UNIT_ASSERT_VALUES_EQUAL(pointer->Get()->Status, NKikimrProto::OK);
            auto* pdisk = reinterpret_cast<NPDisk::TPDisk*>(pointer->Get()->Cookie);
            if (useUring) {
                TGuard<TMutex> guard(pdisk->StateMutex);
                NPDisk::TPDiskTestPeer::ConfigureRouter(*pdisk, [&](NPDisk::TUringRouter& router) {
                    NPDisk::NUringPrivate::TRouterHooks hooks;
                    hooks.AfterAdmission = [&] { if (Armed.load()) { ++Admissions; } };
                    hooks.BeforeTerminalCallback = [&] {
                        if (!Armed.load()) { return; }
                        const auto index = ++Callbacks;
                        if (index == 1) {
                            FirstCallback.Signal();
                            ReleaseFirst.WaitI();
                        } else if (index == 2) {
                            SecondCallback.Signal();
                            ReleaseSecond.WaitI();
                        }
                    };
                    NPDisk::TUringRouterTestPeer::SetHooks(router, std::move(hooks));
                });
            }
            Runtime.WrapInActorContext(NodeWardenId, [&](IActor* actor) {
                NKikimrBlobStorage::TNodeWardenServiceSet incoming;
                FillDDisk(incoming.AddVDisks());
                static_cast<NStorage::TNodeWarden*>(actor)->ApplyServiceSet(incoming, true, false, "attach DDisk");
            });
        }

        ~TRequestedPDiskRestartFixture() {
            Armed.store(false);
            ReleaseFirst.Signal();
            ReleaseSecond.Signal();
            Runtime.FilterFunction = {};
            Runtime.FilterEnqueue = {};
            // Retire all callbacks while the instance-local hook state is alive.
            Runtime.Stop();
        }

        void Send(TActorId recipient, IEventBase* event, ui64 cookie = 0) {
            Runtime.Send(IEventHandle::New(recipient, Edge, event, 0, cookie), NodeId);
        }
        template<class TEvent>
        std::unique_ptr<TEventHandle<TEvent>> Grab() { return Runtime.WaitForEdgeActorEvent<TEvent>(Edge, false); }
        template<class TEvent>
        void ExpectOk() {
            auto reply = Grab<TEvent>();
            UNIT_ASSERT_C(reply->Get()->Record.GetStatus() == TStatus::OK, reply->Get()->Record.DebugString());
        }
        NDDisk::TQueryCredentials Connect(TActorId recipient, bool registerBuffer = true) {
            auto creds = recipient == PBService
                ? NDDisk::TQueryCredentials::ToPersistentBuffer(901, 1, std::nullopt, 0)
                : NDDisk::TQueryCredentials::ToDDisk(901, 1, 0, std::nullopt, 0);
            Send(recipient, new NDDisk::TEvConnect(creds));
            auto reply = Grab<NDDisk::TEvConnectResult>();
            UNIT_ASSERT_C(reply->Get()->Record.GetStatus() == TStatus::OK, reply->Get()->Record.DebugString());
            creds.DDiskInstanceGuid = reply->Get()->Record.GetDDiskInstanceGuid();
            creds.ConnectionToken.emplace(reply->Get()->Record.GetConnectionToken());
            if (recipient == PBService && registerBuffer) {
                // Real PDisk bootstrap can advance virtual time beyond the registration
                // timeout. Wait for its initial chunks before obtaining the registration token.
                const auto pbId = Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(PBService);
                Runtime.Sim([&] {
                    bool ready = false;
                    UNIT_ASSERT(Runtime.WrapInActorContext(pbId, [&](IActor* actor) {
                        ready = static_cast<NDDisk::TDDiskActor*>(actor)->PersistentBufferReady;
                    }));
                    return !ready;
                });
                Send(recipient, new NDDisk::TEvGetPersistentBufferRegistrationToken(creds));
                auto token = Grab<NDDisk::TEvGetPersistentBufferRegistrationTokenResult>();
                UNIT_ASSERT(token->Get()->Record.GetStatus() == TStatus::OK);
                Send(recipient, new NDDisk::TEvRegisterPersistentBuffer(creds, token->Get()->Record.GetToken()));
                ExpectOk<NDDisk::TEvRegisterPersistentBufferResult>();
            }
            return creds;
        }
        void Write(bool pb, const NDDisk::TQueryCredentials& creds, char value, ui64 lsn) {
            auto buffer = TRcBuf::UninitializedPageAligned(4096);
            memset(buffer.GetDataMut(), value, 4096);
            if (pb) {
                auto request = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
                    creds, NDDisk::TBlockSelector(0, 0, 4096), lsn, NDDisk::TWriteInstruction(0));
                request->AddPayload(TRope(std::move(buffer)));
                Send(PBService, request.release(), lsn);
            } else {
                auto request = std::make_unique<NDDisk::TEvWrite>(
                    creds, NDDisk::TBlockSelector(0, 0, 4096), NDDisk::TWriteInstruction(0));
                request->AddPayload(TRope(std::move(buffer)));
                Send(DDiskServiceId, request.release(), lsn);
            }
        }
        void WriteReply(bool pb) {
            if (pb) { ExpectOk<NDDisk::TEvWritePersistentBufferResult>(); }
            else { ExpectOk<NDDisk::TEvWriteResult>(); }
        }
        void Read(bool pb, const NDDisk::TQueryCredentials& creds, char value, ui64 lsn) {
            if (pb) {
                Send(PBService, new NDDisk::TEvReadPersistentBuffer(creds, {0, 0, 4096}, lsn, creds.Generation, {true}));
                auto result = Grab<NDDisk::TEvReadPersistentBufferResult>();
                UNIT_ASSERT_C(result->Get()->Record.GetStatus() == TStatus::OK, result->Get()->Record.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetPayload(0).ConvertToString(), TString(4096, value));
            } else {
                Send(DDiskServiceId, new NDDisk::TEvRead(creds, {0, 0, 4096}, {true}));
                auto result = Grab<NDDisk::TEvReadResult>();
                UNIT_ASSERT_C(result->Get()->Record.GetStatus() == TStatus::OK, result->Get()->Record.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetPayload(0).ConvertToString(), TString(4096, value));
            }
        }

        void Run(bool parentFirst) {
            Cerr << "requested restart: connect parent" << Endl;
            auto parentCreds = Connect(DDiskServiceId);
            Cerr << "requested restart: connect PB" << Endl;
            auto pbCreds = Connect(PBService);
            Cerr << "requested restart: warm parent" << Endl;
            Write(false, parentCreds, 'A', 1);
            WriteReply(false);
            Cerr << "requested restart: warm PB" << Endl;
            Write(true, pbCreds, 'B', 1);
            WriteReply(true);
            // Keep a real additional initialization result alive across restart.
            Send(MakeBlobStoragePDiskID(NodeId, PDiskId), NActors::NewEvent<NPDisk::TEvYardInit>(
                3, TVDiskID(GroupId + 1, 1, 0, 0, 0), 12345, TActorId{}, TActorId{}, 2, 0, true));
            Cerr << "requested restart: retain init" << Endl;
            RetainedInit = Grab<NPDisk::TEvYardInitResult>();
            UNIT_ASSERT_VALUES_EQUAL(RetainedInit->Get()->Status, NKikimrProto::OK);
            Router = std::dynamic_pointer_cast<NPDisk::TUringRouter>(RetainedInit->Get()->UringRouter);
            UNIT_ASSERT(Router);
            Cerr << "requested restart: quiesce actors" << Endl;
            // Checksums-disabled allocation can continue zero-formatting reserve
            // chunks after the warm-up client reply. Retire its actor mailbox work too.
            Runtime.Sim([&] {
                bool busy = false;
                for (const auto service : {DDiskServiceId, PBService}) {
                    const auto id = Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(service);
                    Runtime.WrapInActorContext(id, [&](IActor* actor) {
                        auto& disk = *static_cast<NDDisk::TDDiskActor*>(actor);
                        busy |= disk.GetDirectIoInflight() || !disk.FormattingChunks.empty() || !disk.LogWaiters.empty();
                    });
                }
                return busy;
            });
            NPDisk::TUringRouterTestPeer::WaitSync(*Router);
            const auto parent = LookupDDiskActor();
            const auto child = Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(PBService);
            const auto oldPDisk = Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(MakeBlobStoragePDiskID(NodeId, PDiskId));
            ui32 permissions = 0;
            std::vector<TActorId> gone;
            std::unique_ptr<IEventHandle> replacementBootstrap;
            Runtime.FilterEnqueue = [&](ui32, std::unique_ptr<IEventHandle>& ev, ISchedulerCookie*, TInstant) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::TEvAskWardenRestartPDiskResult::EventType) {
                    UNIT_ASSERT_VALUES_EQUAL(gone.size(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(gone[0], child);
                    UNIT_ASSERT_VALUES_EQUAL(gone[1], parent);
                    ++permissions;
                }
                if (ev->GetTypeRewrite() == TEvents::TEvGone::EventType && (ev->Sender == parent || ev->Sender == child)) {
                    gone.push_back(ev->Sender);
                }
                return true;
            };
            Runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (permissions && ev->GetTypeRewrite() == TEvents::TSystem::Bootstrap
                        && ev->Recipient != oldPDisk
                        && ev->Recipient == Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(MakeBlobStoragePDiskID(NodeId, PDiskId))) {
                    replacementBootstrap = std::move(ev);
                    return false;
                }
                return true;
            };
            Cerr << "requested restart: arm native callbacks" << Endl;
            Armed.store(true);
            Write(!parentFirst, parentFirst ? parentCreds : pbCreds, parentFirst ? 'C' : 'D', 2);
            Runtime.Sim([&] { return Callbacks.load() == 0; });
            Cerr << "requested restart: first callback" << Endl;
            FirstCallback.WaitI();
            Write(parentFirst, parentFirst ? pbCreds : parentCreds, parentFirst ? 'D' : 'C', 2);
            Cerr << "requested restart: admit second" << Endl;
            Runtime.Sim([&] { return Admissions.load() < 2; });
            UNIT_ASSERT_VALUES_EQUAL(Admissions.load(), 2);
            Runtime.WrapInActorContext(NodeWardenId, [&](IActor* actor) {
                auto& warden = *static_cast<NStorage::TNodeWarden*>(actor);
                NKikimrBlobStorage::TNodeWardenServiceSet incoming;
                auto* pdisk = incoming.AddPDisks();
                *pdisk = NStorage::TNodeWardenTestPeer::GetPDisk(warden, PDiskId);
                pdisk->SetEntityStatus(NKikimrBlobStorage::RESTART);
                warden.ApplyServiceSet(incoming, true, false, "requested restart");
            });
            auto assertFence = [&] {
                Send(parent, new NDDisk::TEvConnect());
                auto rejected = Grab<NDDisk::TEvConnectResult>();
                UNIT_ASSERT(rejected->Get()->Record.GetStatus() == TStatus::SESSION_MISMATCH);
                UNIT_ASSERT_VALUES_EQUAL(permissions, 0);
                UNIT_ASSERT_VALUES_EQUAL(LookupDDiskActor(), parent);
                const auto currentChild = Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(PBService);
                UNIT_ASSERT(!currentChild || currentChild == child);
                UNIT_ASSERT_VALUES_EQUAL(Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(MakeBlobStoragePDiskID(NodeId, PDiskId)), oldPDisk);
                UNIT_ASSERT(std::find(gone.begin(), gone.end(), parent) == gone.end());
            };
            Cerr << "requested restart: release first" << Endl;
            assertFence();
            ReleaseFirst.Signal();
            WriteReply(!parentFirst);
            Cerr << "requested restart: second callback" << Endl;
            SecondCallback.WaitI();
            assertFence();
            Cerr << "requested restart: release second" << Endl;
            ReleaseSecond.Signal();
            WriteReply(parentFirst);
            Armed.store(false);
            Cerr << "requested restart: replacement bootstrap" << Endl;
            Runtime.Sim([&] { return !replacementBootstrap; });
            UNIT_ASSERT(replacementBootstrap);
            UNIT_ASSERT_VALUES_EQUAL(gone.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(gone[0], child);
            UNIT_ASSERT_VALUES_EQUAL(gone[1], parent);
            UNIT_ASSERT_VALUES_EQUAL(permissions, 1);
            UNIT_ASSERT(NPDisk::TUringRouterTestPeer::Retired(*Router));
            struct TRejected : NPDisk::TUringOperationBase {
                ui32 Callbacks = 0;
                void OnComplete(TActorSystem*) noexcept override { ++Callbacks; }
                void OnDrop(TActorSystem*) noexcept override { ++Callbacks; }
            } rejected;
            alignas(4096) char buffer[4096];
            rejected.SetOperationType(NPDisk::TUringOperationBase::EREAD);
            rejected.PrepareIov(buffer, sizeof(buffer), 0);
            UNIT_ASSERT(!RetainedInit->Get()->UringRouter->Read(&rejected));
            UNIT_ASSERT_VALUES_EQUAL(rejected.Callbacks, 0);
            TFile probe(TempDir() + "/pdisk.dat", OpenExisting | RdWr);
            UNIT_ASSERT_VALUES_EQUAL(flock(probe.GetHandle(), LOCK_EX | LOCK_NB), 0);
            UNIT_ASSERT_VALUES_EQUAL(flock(probe.GetHandle(), LOCK_UN), 0);
            probe.Close();
            Runtime.FilterFunction = {};
            Runtime.Send(std::move(replacementBootstrap), NodeId);
            Runtime.Sim([&] { return !LookupDDiskActor() || LookupDDiskActor() == parent; });
            UNIT_ASSERT_UNEQUAL(LookupDDiskActor(), parent);
            Cerr << "requested restart: reconnect" << Endl;
            parentCreds = Connect(DDiskServiceId);
            pbCreds = Connect(PBService, false);
            UNIT_ASSERT_UNEQUAL(Runtime.GetNode(NodeId)->ActorSystem->LookupLocalService(PBService), child);
            Read(false, parentCreds, 'C', 2);
            Read(true, pbCreds, 'D', 2);
            Write(false, parentCreds, 'E', 3);
            WriteReply(false);
            Write(true, pbCreds, 'F', 3);
            WriteReply(true);
            Read(false, parentCreds, 'E', 3);
            Read(true, pbCreds, 'F', 3);
            UNIT_ASSERT_VALUES_EQUAL(permissions, 1);
        }
    };

    Y_UNIT_TEST(RequestedPDiskRestartFixtureRegistersPersistentBufferWithFallback) {
        TRequestedPDiskRestartFixture fixture(false);
        fixture.Connect(fixture.DDiskServiceId);
        const auto creds = fixture.Connect(fixture.PBService);
        fixture.Write(true, creds, 'B', 1);
        fixture.WriteReply(true);
        fixture.Read(true, creds, 'B', 1);
    }

    Y_UNIT_TEST(RequestedPDiskRestartDrainsBothNativeCompletionOrders) {
        if (!NPDisk::RequireUring()) { return; }
        for (const bool parentFirst : {false, true}) {
            TRequestedPDiskRestartFixture fixture;
            fixture.Run(parentFirst);
        }
    }

    // https://github.com/ydb-platform/ydb/issues/60347
    // Zero MaxChunkRestoreInflight never starts a restore read and zero UpdateFreeSpaceInfoMilliseconds
    // makes the buffer poll PDisk without a delay, so node warden must keep the defaults for them.
    Y_UNIT_TEST(TestPersistentBufferZeroConfigValuesAreRejected) {
        const NDDisk::TPersistentBufferFormat defaults;
        UNIT_ASSERT_GT(defaults.MaxChunkRestoreInflight, 0u);
        UNIT_ASSERT_GT(defaults.UpdateFreeSpaceInfoMilliseconds, 0u);

        NYdb::NBS::NProto::TPBufferConfig pbufferConfig;
        pbufferConfig.SetMaxChunkRestoreInflight(0);
        pbufferConfig.SetUpdateFreeSpaceInfoMilliseconds(0);
        TDDiskLifecycleTestSetup setup(false, true, pbufferConfig);

        const TActorId actorId = setup.LookupDDiskActor();
        ui32 maxChunkRestoreInflight = 0;
        ui32 updateFreeSpaceInfoMilliseconds = 0;
        UNIT_ASSERT(setup.Runtime.WrapInActorContext(actorId, [&](IActor* actor) {
            const auto& format = static_cast<NDDisk::TDDiskActor*>(actor)->PersistentBufferFormat;
            maxChunkRestoreInflight = format.MaxChunkRestoreInflight;
            updateFreeSpaceInfoMilliseconds = format.UpdateFreeSpaceInfoMilliseconds;
        }));
        UNIT_ASSERT_VALUES_EQUAL(maxChunkRestoreInflight, defaults.MaxChunkRestoreInflight);
        UNIT_ASSERT_VALUES_EQUAL(updateFreeSpaceInfoMilliseconds, defaults.UpdateFreeSpaceInfoMilliseconds);
    }
#endif

    Y_UNIT_TEST(TestDDiskDeleteStopsRunningActor) {
        TDDiskLifecycleTestSetup setup;
        const TActorId actorId = setup.LookupDDiskActor();

        setup.DeleteDDisk();
        setup.DispatchUntil([&] { return !setup.IsActorAlive(actorId); },
            "DDisk actor must stop after its VDisk is deleted");
    }

    Y_UNIT_TEST(TestDDiskGoneAllowsRestart) {
        TDDiskLifecycleTestSetup setup;
        const TActorId previousActorId = setup.LookupDDiskActor();

        setup.RestartDDisk();
        setup.DispatchUntil([&] {
            const TActorId currentActorId = setup.LookupDDiskActor();
            return currentActorId && currentActorId != previousActorId;
        }, "NodeWarden must restart DDisk after receiving TEvGone");

        UNIT_ASSERT(!setup.IsActorAlive(previousActorId));
        UNIT_ASSERT(setup.IsActorAlive(setup.LookupDDiskActor()));
    }

    Y_UNIT_TEST(TestDeletedDDiskIncarnationFencesRecreationUntilGone) {
        TDDiskLifecycleTestSetup setup;
        const auto oldActor = setup.LookupDDiskActor();
        std::unique_ptr<IEventHandle> gone;
        std::unique_ptr<IEventHandle> slay;
        setup.Runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvents::TEvGone::EventType && ev->Sender == oldActor) {
                gone = std::move(ev);
                return false;
            }
            if (ev->GetTypeRewrite() == NPDisk::TEvSlay::EventType) {
                slay = std::move(ev);
                return false;
            }
            return true;
        };
        setup.DeleteDDisk();
        setup.DispatchUntil([&] { return bool(gone); }, "The real DDisk must publish Gone");
        setup.DispatchUntil([&] { return bool(slay); }, "Slot deletion must request PDisk slay");
        const auto* request = slay->Get<NPDisk::TEvSlay>();
        setup.Runtime.Send(IEventHandle::New(setup.NodeWardenId, slay->Recipient,
            NActors::NewEvent<NPDisk::TEvSlayResult>(NKikimrProto::OK, 0, request->VDiskId,
                request->SlayOwnerRound, setup.PDiskId, setup.VDiskSlotId, TString{})), setup.NodeId);
        setup.DispatchUntil([&] {
            bool complete = false;
            setup.Runtime.WrapInActorContext(setup.NodeWardenId, [&](IActor* actor) {
                complete = static_cast<NStorage::TNodeWarden*>(actor)->SlayInFlight.empty();
            });
            return complete;
        }, "Slay must complete before recreating the slot");
        setup.Runtime.WrapInActorContext(setup.NodeWardenId, [&](IActor* actor) {
            auto& warden = *static_cast<NStorage::TNodeWarden*>(actor);
            NKikimrBlobStorage::TNodeWardenServiceSet incoming;
            setup.FillDDisk(incoming.AddVDisks());
            warden.ApplyServiceSet(incoming, true, false, "recreate while Gone is held");
            const auto& record = warden.LocalVDisks.at({setup.NodeId, setup.PDiskId, setup.VDiskSlotId});
            UNIT_ASSERT(!record.RuntimeData);
            UNIT_ASSERT(warden.DDiskActors.contains(oldActor));
        });
        setup.Runtime.FilterFunction = {};
        setup.Runtime.Send(std::move(gone), setup.NodeId);
        setup.DispatchUntil([&] {
            const auto current = setup.LookupDDiskActor();
            return current && current != oldActor && setup.IsActorAlive(current);
        }, "Replacement starts only after old incarnation Gone");
    }

    struct TStaticGroupProxyTestSetup {
        TTestActorSystem Runtime;
        ui32 NodeId = 1;
        ui32 StaticGroupId;
        TActorId NodeWardenId;

        TStaticGroupProxyTestSetup(ui32 maxStaticNodeId, bool enableProxyMock = false, const TString& configDirPath = {})
            : Runtime(1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>())
            , StaticGroupId(TGroupID(EGroupConfigurationType::Static, 1, 0).GetRaw())
        {
            Runtime.SetupNodeSubSystems = [](ui32, TActorSystemSetup* setup) {
                setup->RegisterSubSystem<IPDiskSubsystem>(CreatePDiskSubsystem());
            };
            Runtime.Start();

            auto& appData = *Runtime.GetNode(1)->AppData;
            appData.DomainsInfo->AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("dom", 1).Release());
            appData.DynamicNameserviceConfig = new TDynamicNameserviceConfig();
            appData.DynamicNameserviceConfig->MaxStaticNodeId = maxStaticNodeId;

            TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig(new TNodeWardenConfig());
            nodeWardenConfig->ConfigDirPath = configDirPath;
            ObtainStaticKey(&nodeWardenConfig->StaticKey);

            auto* serviceSet = nodeWardenConfig->BlobStorageConfig->MutableServiceSet();
            serviceSet->SetEnableProxyMock(enableProxyMock);
            auto* group = serviceSet->AddGroups();
            group->SetGroupID(StaticGroupId);
            group->SetGroupGeneration(1);
            group->SetErasureSpecies(TErasureType::ErasureNone);
            auto* ring = group->AddRings();
            auto* failDomain = ring->AddFailDomains();
            auto* vdiskLoc = failDomain->AddVDiskLocations();
            vdiskLoc->SetNodeID(NodeId);
            vdiskLoc->SetPDiskID(1);
            vdiskLoc->SetVDiskSlotID(0);
            vdiskLoc->SetPDiskGuid(12345);

            IActor* ac = CreateBSNodeWarden(nodeWardenConfig.Release());
            NodeWardenId = Runtime.Register(ac, NodeId);
            Runtime.RegisterService(MakeBlobStorageNodeWardenID(NodeId), NodeWardenId);
        }

        void Bootstrap() {
            Runtime.WrapInActorContext(NodeWardenId, [](IActor* wardenActor) {
                auto& warden = *dynamic_cast<NStorage::TNodeWarden*>(wardenActor);
                warden.Bootstrap();
            });
        }

        bool HasGroupProxy() {
            bool result = false;
            Runtime.WrapInActorContext(NodeWardenId, [this, &result](IActor* wardenActor) {
                auto& warden = *dynamic_cast<NStorage::TNodeWarden*>(wardenActor);
                result = warden.HasGroupProxy(StaticGroupId);
            });
            return result;
        }

        void SimulateForwardedRequest() {
            Runtime.WrapInActorContext(NodeWardenId, [this](IActor* wardenActor) {
                auto& warden = *dynamic_cast<NStorage::TNodeWarden*>(wardenActor);
                TActorId sender = Runtime.AllocateEdgeActor(NodeId);
                TActorId proxyId = MakeBlobStorageProxyID(StaticGroupId);
                TAutoPtr<IEventHandle> handle(IEventHandle::New(
                    warden.SelfId(),
                    sender,
                    NActors::NewEvent<TEvBlobStorage::TEvStatus>(TInstant::Max()),
                    IEventHandle::FlagForwardOnNondelivery,
                    0,
                    &proxyId
                ));
                warden.HandleForwarded(handle);
            });
        }
    };

    Y_UNIT_TEST(RejectSplitControllerYaml) {
        TTempDir dir;
        TStaticGroupProxyTestSetup setup(100, false, dir.Name());
        setup.Bootstrap();
        const auto send = [&](const NKikimrBlobStorage::TYamlConfig& yaml) {
            auto ev = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, setup.NodeId);
            ev->Record.MutableYamlConfig()->CopyFrom(yaml);
            setup.Runtime.Send(IEventHandle::New(setup.NodeWardenId, {}, ev.release()), setup.NodeId);
            setup.Runtime.Sim([&] { return setup.Runtime.HasImmediateEvents(); });
        };

        const TString original = "metadata: {kind: MainConfig, cluster: test, version: 1}\nconfig: {}\n";
        const auto main = (dir.Path() / "config.yaml").GetPath();
        NKikimrBlobStorage::TYamlConfig yaml;
        yaml.SetMainConfigVersion(1);
        yaml.SetCompressedMainConfig(NYamlConfig::CompressYamlString(original));
        send(yaml);
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(main).ReadAll(), original);

        yaml.SetMainConfigVersion(2);
        yaml.SetCompressedMainConfig(NYamlConfig::CompressYamlString("metadata: {kind: MainConfig, cluster: test, version: 2}\nconfig: {}\n"));
        // The controller can send only the version when the storage section hasn't changed.
        yaml.SetStorageConfigVersion(0);
        send(yaml);
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(main).ReadAll(), original);
        yaml.SetCompressedStorageConfig(NYamlConfig::CompressYamlString("metadata: {kind: StorageConfig, cluster: test, version: 0}\nconfig: {}\n"));
        send(yaml);
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(main).ReadAll(), original);
        UNIT_ASSERT(!(dir.Path() / "storage.yaml").Exists());
    }

    Y_UNIT_TEST(TestDynamicNodeLazyStaticGroupProxyCreation) {
        // MaxStaticNodeId = 0 means node 1 is a dynamic node
        TStaticGroupProxyTestSetup setup(0);
        setup.Bootstrap();

        UNIT_ASSERT_C(!setup.HasGroupProxy(),
            "Static group proxy should not be created at startup on dynamic node");

        setup.SimulateForwardedRequest();

        UNIT_ASSERT_C(setup.HasGroupProxy(),
            "Static group proxy should be created on-demand after a request on dynamic node");
    }

    Y_UNIT_TEST(TestStaticNodeLazyStaticGroupProxyCreation) {
        // MaxStaticNodeId = 100 means node 1 is a static node
        TStaticGroupProxyTestSetup setup(100);
        setup.Bootstrap();

        UNIT_ASSERT_C(!setup.HasGroupProxy(),
            "Static group proxy should NOT be created at startup even on static node");

        setup.SimulateForwardedRequest();

        UNIT_ASSERT_C(setup.HasGroupProxy(),
            "Static group proxy should be created on-demand after a request on static node");
    }

    void CheckGroupResolverClockStep(bool disconnectRetry) {
        const ui32 nodeCount = disconnectRetry ? 3 : 4;
        TTestActorSystem runtime(nodeCount);
        runtime.Start();

        std::set<TActorId> wardenEdges;
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
        for (ui32 nodeId = 1; nodeId <= nodeCount; ++nodeId) {
            const auto edge = runtime.AllocateEdgeActor(nodeId);
            runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), edge);
            wardenEdges.insert(edge);
            nodes->emplace_back().NodeId = nodeId;
        }
        const auto nameservice = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(GetNameserviceActorId(), nameservice);

        NStorage::TNodeWarden warden(MakeIntrusive<TNodeWardenConfig>());
        const ui32 groupId = TGroupID(EGroupConfigurationType::Dynamic, 1, 100).GetRaw();
        const auto resolverId = runtime.Register(warden.CreateGroupResolverActor(groupId), 1);
        const auto request = runtime.WaitForEdgeActorEvent<TEvInterconnect::TEvListNodes>(nameservice, false);
        UNIT_ASSERT_VALUES_EQUAL(request->Sender, resolverId);
        runtime.SetWallClockOffset(TDuration::Hours(2));
        runtime.Send(IEventHandle::New(resolverId, nameservice, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes)), 1);

        auto waitQuery = [&]() -> ui32 {
            auto query = runtime.WaitForEdgeActorEvent(wardenEdges);
            UNIT_ASSERT_VALUES_EQUAL(query->GetTypeRewrite(), TEvNodeWardenQueryGroupInfo::EventType);
            UNIT_ASSERT_VALUES_EQUAL(query->Get<TEvNodeWardenQueryGroupInfo>()->Record.GetGroupId(), groupId);
            return query->Cookie;
        };
        std::set<ui32> initialQueries;
        for (ui32 i = 0; i < 3; ++i) {
            initialQueries.insert(waitQuery());
        }
        UNIT_ASSERT_VALUES_EQUAL(initialQueries.size(), 3);

        constexpr ui32 retriedNode = 2;
        if (disconnectRetry) {
            runtime.Send(IEventHandle::New(resolverId, nameservice,
                NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(retriedNode)), 1);
            runtime.Sim([&] { return runtime.HasImmediateEvents(); });
        }

        const TDuration timeout = disconnectRetry ? TDuration::Seconds(1) : TDuration::Seconds(3);
        const TInstant start = runtime.GetClock();
        runtime.SetWallClockOffset(TDuration::Hours(1));
        const ui32 nextNode = waitQuery();
        UNIT_ASSERT_VALUES_EQUAL(runtime.GetClock(), start + timeout);
        if (disconnectRetry) {
            UNIT_ASSERT_VALUES_EQUAL(nextNode, retriedNode);
        } else {
            UNIT_ASSERT(!initialQueries.contains(nextNode));
            // The fourth node's timeout was armed with the clocks apart. Let it start a new round.
            runtime.SetWallClockOffset(TDuration::Hours(3));
            waitQuery();
            UNIT_ASSERT_VALUES_EQUAL(runtime.GetClock(), start + timeout + timeout + TDuration::MilliSeconds(100));
        }
        runtime.Stop();
    }

    Y_UNIT_TEST(GroupResolverQueryTimeoutSurvivesWallClockStepBack) {
        CheckGroupResolverClockStep(false);
    }

    Y_UNIT_TEST(GroupResolverNodeRetrySurvivesWallClockStepBack) {
        CheckGroupResolverClockStep(true);
    }

    Y_UNIT_TEST(GroupResolverDiscardsDisconnectTimersAfterNewRound) {
        TTestActorSystem runtime(3);
        runtime.Start();
        std::set<TActorId> edges;
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
        for (ui32 nodeId = 1; nodeId <= 3; ++nodeId) {
            const auto edge = runtime.AllocateEdgeActor(nodeId);
            runtime.RegisterService(MakeBlobStorageNodeWardenID(nodeId), edge);
            edges.insert(edge);
            nodes->emplace_back().NodeId = nodeId;
        }
        const auto nameservice = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(GetNameserviceActorId(), nameservice);
        NStorage::TNodeWarden warden(MakeIntrusive<TNodeWardenConfig>());
        const ui32 groupId = TGroupID(EGroupConfigurationType::Dynamic, 1, 100).GetRaw();
        const auto resolver = runtime.Register(warden.CreateGroupResolverActor(groupId), 1);
        runtime.WaitForEdgeActorEvent<TEvInterconnect::TEvListNodes>(nameservice, false);
        runtime.Send(IEventHandle::New(resolver, nameservice, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes)), 1);

        auto round = [&](bool replyToAll) {
            std::set<ui32> queried;
            for (ui32 i = 0; i < 3; ++i) {
                const auto query = runtime.WaitForEdgeActorEvent(edges);
                UNIT_ASSERT_VALUES_EQUAL(query->GetTypeRewrite(), TEvNodeWardenQueryGroupInfo::EventType);
                UNIT_ASSERT(queried.insert(query->Cookie).second);
                if (replyToAll || query->Cookie == 1) {
                    runtime.Send(IEventHandle::New(resolver, query->GetRecipientRewrite(),
                        NActors::NewEvent<TEvNodeWardenGroupInfo>(), 0, query->Cookie), 1);
                }
            }
        };
        round(true);
        const auto start = runtime.GetClock();
        for (ui32 nodeId : {2, 3}) {
            runtime.Schedule(TDuration::MilliSeconds(nodeId == 2 ? 50 : 60), IEventHandle::New(resolver, nameservice,
                NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(nodeId)), nullptr, 1);
        }
        round(false);
        UNIT_ASSERT_VALUES_EQUAL(runtime.GetClock(), start + TDuration::MilliSeconds(100));

        // Both remote queries are still in flight when the old disconnect timers fire.
        const auto done = runtime.AllocateEdgeActor(1);
        edges.insert(done);
        runtime.Schedule(TDuration::Seconds(1), IEventHandle::New(done, {}, NActors::NewEvent<TEvents::TEvWakeup>()), nullptr, 1);
        const auto next = runtime.WaitForEdgeActorEvent(edges);
        UNIT_ASSERT_VALUES_EQUAL(next->GetTypeRewrite(), TEvents::TEvWakeup::EventType);
        runtime.Stop();
    }

    Y_UNIT_TEST(GroupResolverBacksOffWhenNoPeerHostsGroup) {
        TTestActorSystem runtime(1);
        runtime.Start();
        const auto edge = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStorageNodeWardenID(1), edge);
        const auto nameservice = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(GetNameserviceActorId(), nameservice);

        NStorage::TNodeWarden warden(MakeIntrusive<TNodeWardenConfig>());
        const ui32 groupId = TGroupID(EGroupConfigurationType::Dynamic, 1, 100).GetRaw();
        const auto resolverId = runtime.Register(warden.CreateGroupResolverActor(groupId), 1);
        runtime.WaitForEdgeActorEvent<TEvInterconnect::TEvListNodes>(nameservice, false);
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
        nodes->emplace_back().NodeId = 1;
        runtime.Send(IEventHandle::New(resolverId, nameservice, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes)), 1);

        auto query = runtime.WaitForEdgeActorEvent({edge});
        UNIT_ASSERT_VALUES_EQUAL(query->GetTypeRewrite(), TEvNodeWardenQueryGroupInfo::EventType);
        for (ui32 delayMs : {100, 200, 400, 800, 1000, 1000, 1000}) {
            const auto start = runtime.GetClock();
            runtime.Send(IEventHandle::New(resolverId, edge, NActors::NewEvent<TEvNodeWardenGroupInfo>(), 0, query->Cookie), 1);
            query = runtime.WaitForEdgeActorEvent({edge});
            UNIT_ASSERT_VALUES_EQUAL(query->GetTypeRewrite(), TEvNodeWardenQueryGroupInfo::EventType);
            UNIT_ASSERT_VALUES_EQUAL(runtime.GetClock(), start + TDuration::MilliSeconds(delayMs));
        }
        runtime.Stop();
    }

    enum class EResolverReply { DuplicateIds, MismatchedGroup, LateQuorum };

    void CheckGroupResolverReplies(EResolverReply scenario) {
        TTestActorSystem runtime(1);
        runtime.Start();
        const auto edge = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(MakeBlobStorageNodeWardenID(1), edge);
        const auto nameservice = runtime.AllocateEdgeActor(1);
        runtime.RegisterService(GetNameserviceActorId(), nameservice);

        NStorage::TNodeWarden warden(MakeIntrusive<TNodeWardenConfig>());
        const ui32 groupId = TGroupID(EGroupConfigurationType::Dynamic, 1, 100).GetRaw();
        const auto resolverId = runtime.Register(warden.CreateGroupResolverActor(groupId), 1);
        runtime.WaitForEdgeActorEvent<TEvInterconnect::TEvListNodes>(nameservice, false);
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
        nodes->emplace_back().NodeId = 1;
        runtime.Send(IEventHandle::New(resolverId, nameservice, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes)), 1);

        auto reply = [&](std::optional<ui32> payloadGroupId, TDuration delay = TDuration::Zero()) {
            auto query = runtime.WaitForEdgeActorEvent({edge});
            UNIT_ASSERT_VALUES_EQUAL(query->GetTypeRewrite(), TEvNodeWardenQueryGroupInfo::EventType);
            UNIT_ASSERT_VALUES_EQUAL(query->Get<TEvNodeWardenQueryGroupInfo>()->Record.GetGroupId(), groupId);

            auto* response = NActors::NewEvent<TEvNodeWardenGroupInfo>();
            response->Record.AddStartedGroupIds(groupId);
            if (scenario == EResolverReply::DuplicateIds) {
                response->Record.AddStartedGroupIds(groupId);
            }
            if (payloadGroupId) {
                auto* group = response->Record.MutableGroup();
                group->SetGroupID(*payloadGroupId);
                group->SetGroupGeneration(1);
                group->SetErasureSpecies(TErasureType::ErasureNone);
                auto* location = group->AddRings()->AddFailDomains()->AddVDiskLocations();
                location->SetNodeID(1);
                location->SetPDiskID(1);
                location->SetVDiskSlotID(0);
            }
            runtime.Schedule(delay, IEventHandle::New(query->Sender, edge, response, 0, query->Cookie), nullptr, 1);
            return runtime.GetClock() + delay;
        };

        if (scenario == EResolverReply::DuplicateIds) {
            reply(std::nullopt);
        } else if (scenario == EResolverReply::MismatchedGroup) {
            reply(groupId + 1);
        }
        // The only reply arrives after the 3s query timeout, before the 100ms retry.
        const auto delay = scenario == EResolverReply::LateQuorum ? TDuration::MilliSeconds(3050) : TDuration::Zero();
        const auto replyAt = reply(groupId, delay);

        const auto update = runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvUpdateGroupInfo>(edge, false);
        if (scenario == EResolverReply::LateQuorum) {
            UNIT_ASSERT_VALUES_EQUAL(runtime.GetClock(), replyAt);
        }
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->GroupId.GetRawId(), groupId);
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->GroupGeneration, 1);
        UNIT_ASSERT(update->Get()->GroupInfo);
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->GroupInfo->GetGroupID(), groupId);
        runtime.Stop();
    }

    Y_UNIT_TEST(GroupResolverIgnoresDuplicateStartedGroupIds) {
        CheckGroupResolverReplies(EResolverReply::DuplicateIds);
    }

    Y_UNIT_TEST(GroupResolverIgnoresMismatchedGroupInfo) {
        CheckGroupResolverReplies(EResolverReply::MismatchedGroup);
    }

    Y_UNIT_TEST(GroupResolverAcceptsLateQuorumDuringBackoff) {
        CheckGroupResolverReplies(EResolverReply::LateQuorum);
    }

    Y_UNIT_TEST(TestUnknownStaticGroupPendingRequestsForwardedAfterConfig) {
        TStaticGroupProxyTestSetup setup(100, true);
        setup.Bootstrap();

        const ui32 groupId = TGroupID(EGroupConfigurationType::Static, 1, 1).GetRaw();
        UNIT_ASSERT(groupId != 0 && groupId != setup.StaticGroupId);
        const TActorId proxyService = MakeBlobStorageProxyID(groupId);
        const TActorId nodeWardenService = MakeBlobStorageNodeWardenID(setup.NodeId);
        const TActorId sender = setup.Runtime.AllocateEdgeActor(setup.NodeId);
        const auto deadline = setup.Runtime.GetClock() + TDuration::Seconds(5);
        for (ui64 cookie : {41, 42}) {
            setup.Runtime.Send(IEventHandle::New(proxyService, sender,
                NActors::NewEvent<TEvBlobStorage::TEvStatus>(TInstant::Max()), IEventHandle::FlagForwardOnNondelivery,
                cookie, &nodeWardenService), setup.NodeId);
        }

        setup.Runtime.Sim([&] {
            UNIT_ASSERT(setup.Runtime.GetClock() < deadline);
            bool queued = false;
            setup.Runtime.WrapInActorContext(setup.NodeWardenId, [&](IActor* actor) {
                const auto& warden = *static_cast<NStorage::TNodeWarden*>(actor);
                UNIT_ASSERT(!warden.Groups.contains(groupId));
                const auto it = warden.GroupPendingQueue.find(groupId);
                queued = it != warden.GroupPendingQueue.end() && it->second.size() == 2;
            });
            return !queued;
        });

        NKikimrBlobStorage::TGroupInfo group;
        setup.Runtime.WrapInActorContext(setup.NodeWardenId, [&](IActor* actor) {
            const auto& warden = *static_cast<NStorage::TNodeWarden*>(actor);
            group = *warden.Groups.at(setup.StaticGroupId).Group;
        });
        group.SetGroupID(groupId);
        setup.Runtime.Send(IEventHandle::New(setup.NodeWardenId, sender,
            NActors::NewEvent<TEvBlobStorage::TEvUpdateGroupInfo>(TGroupId::FromValue(groupId),
                group.GetGroupGeneration(), group)), setup.NodeId);

        for (ui64 cookie : {41, 42}) {
            const auto response = setup.Runtime.WaitForEdgeActorEvent<TEvBlobStorage::TEvStatusResult>(sender, false);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
            UNIT_ASSERT(setup.Runtime.GetClock() < deadline);
            setup.Runtime.WrapInActorContext(setup.NodeWardenId, [&](IActor* actor) {
                const auto& warden = *static_cast<NStorage::TNodeWarden*>(actor);
                UNIT_ASSERT(!warden.GroupPendingQueue.contains(groupId));
                UNIT_ASSERT(warden.TimeoutToQueue.empty());
                UNIT_ASSERT_VALUES_EQUAL(response->Sender, warden.Groups.at(groupId).ProxyId);
            });
        }
    }

}

} // namespace NBlobStorageNodeWardenTest
} // namespace NKikimr
