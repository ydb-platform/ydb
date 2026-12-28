#include <ydb/core/nbs/cloud/blockstore/bootstrap/bootstrap.h>
#include <ydb/core/nbs/cloud/blockstore/bootstrap/nbs_service.h>
#include <ydb/core/nbs/cloud/blockstore/config/protos/storage.pb.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/volume/volume.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/disable_copy.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blockstore/core/blockstore.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/volume.h>
#include <ydb/core/protos/blockstore_config.pb.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <ydb/library/actors/core/mon.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/fs.h>

namespace NYdb::NBS::NStorage {

using namespace NKikimr;
using namespace NBlockStore;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TNbs1Service = NNbs1CompatApi::NBlockStore::TEvService;
using TNbs1Volume = NNbs1CompatApi::NBlockStore::TEvVolume;

constexpr ui64 DefaultVolumeBlockCount = 32768;
constexpr ui64 DefaultStripeSize = 512_KB;
constexpr ui64 DefaultVChunkSize = NBlockStore::MaxVChunkSize;
const TString DDiskPoolName = "ddp1";
const TString PersistentBufferDDiskPoolName = "ddp1";
const ui64 VolumeTabletId = MakeTabletID(1, 0, 1);

struct TScopedNbsService: TDisableCopyMove
{
    explicit TScopedNbsService(const NKikimrConfig::TNbsConfig& nbsConfig)
    {
        CreateNbsService(nbsConfig);
        StartNbsService();
    }

    ~TScopedNbsService()
    {
        StopNbsService();
    }
};

NKikimrConfig::TNbsConfig CreateNbsConfig()
{
    NKikimrConfig::TNbsConfig nbsConfig;
    auto* storageConfig = nbsConfig.MutableNbsStorageConfig();
    storageConfig->SetDDiskPoolName(DDiskPoolName);
    storageConfig->SetPersistentBufferDDiskPoolName(
        PersistentBufferDDiskPoolName);
    storageConfig->SetVChunkSize(DefaultVChunkSize);
    storageConfig->SetStripeSize(DefaultStripeSize);
    storageConfig->MutableOracleConfig()->SetMaxInflightWritesForDirectWrite(0);
    return nbsConfig;
}

std::unique_ptr<TScopedNbsService> SetupStorage(TEnvironmentSetup& env)
{
    env.CreateBoxAndPool();
    env.Sim(TDuration::Seconds(30));

    {
        NKikimrBlobStorage::TConfigRequest request;
        auto* cmd = request.AddCommand()->MutableDefineDDiskPool();
        cmd->SetBoxId(1);
        cmd->SetName(DDiskPoolName);
        auto* g = cmd->MutableGeometry();
        g->SetRealmLevelBegin(10);
        g->SetRealmLevelEnd(20);
        g->SetDomainLevelBegin(10);
        g->SetDomainLevelEnd(40);
        g->SetNumFailRealms(1);
        g->SetNumFailDomainsPerFailRealm(5);
        g->SetNumVDisksPerFailDomain(1);
        cmd->AddPDiskFilter()->AddProperty()->SetType(
            NKikimrBlobStorage::EPDiskType::ROT);
        cmd->SetNumDDiskGroups(3);
        auto res = env.Invoke(request);
        UNIT_ASSERT_C(res.GetSuccess(), res.GetErrorDescription());
    }

    return std::make_unique<TScopedNbsService>(CreateNbsConfig());
}

void WaitForTabletBoot(TEnvironmentSetup& env)
{
    env.Runtime->CreateTestBootstrapper(
        TTestActorSystem::CreateTestTabletInfo(
            VolumeTabletId,
            TTabletTypes::Unknown,
            env.Settings.Erasure.GetErasure(),
            env.GroupId,
            3),
        &CreateVolumeTablet,
        env.Settings.ControllerNodeId);

    bool working = true;
    env.Runtime->Sim(
        [&] { return working; },
        [&](IEventHandle& event)
        { working = event.GetTypeRewrite() != TEvTablet::EvBoot; });
}

void ConfigureVolume(TEnvironmentSetup& env, const TString& diskId)
{
    NKikimrBlockStore::TVolumeConfig volumeConfig;
    volumeConfig.SetDiskId(diskId);
    volumeConfig.SetBlockSize(DefaultBlockSize);
    volumeConfig.SetStoragePoolName(DDiskPoolName);
    volumeConfig.SetStorageMediaKind(
        NYdb::NBS::NProto::STORAGE_MEDIA_SSD_DIRECT_MIRROR3OF5_GROUP);
    volumeConfig.AddPartitions()->SetBlockCount(DefaultVolumeBlockCount);

    auto updateEvent =
        std::make_unique<NKikimr::TEvBlockStore::TEvUpdateVolumeConfig>();
    updateEvent->Record.MutableVolumeConfig()->CopyFrom(volumeConfig);
    updateEvent->Record.SetTxId(1);

    const TActorId edge = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    env.Runtime->SendToPipe(
        VolumeTabletId,
        edge,
        updateEvent.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());

    auto response = env.WaitForEdgeActorEvent<
        NKikimr::TEvBlockStore::TEvUpdateVolumeConfigResponse>(edge);
    UNIT_ASSERT(response->Get()->Record.GetStatus() == NKikimrBlockStore::OK);

    env.Sim(TDuration::Seconds(10));
}

TString SocketPath(const TString& diskId)
{
    return "/tmp/" + diskId + ".sock";
}

TActorId GetLoadActorAdapterActorId(
    TEnvironmentSetup& env,
    const TActorId& edge)
{
    auto request =
        std::make_unique<TEvService::TEvGetLoadActorAdapterActorIdRequest>();
    env.Runtime->SendToPipe(
        VolumeTabletId,
        edge,
        request.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());

    auto res = env.WaitForEdgeActorEvent<
        TEvService::TEvGetLoadActorAdapterActorIdResponse>(edge, false);
    UNIT_ASSERT(res);
    NActors::TActorId loadActorAdapter;
    const auto& actorIdStr = res->Get()->Record.GetActorId();
    UNIT_ASSERT(loadActorAdapter.Parse(actorIdStr.data(), actorIdStr.size()));
    return loadActorAdapter;
}

void WriteBlock(
    TEnvironmentSetup& env,
    const TActorId& loadActorAdapter,
    const TActorId& edge,
    ui64 index,
    const TString& data)
{
    auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
    request->Record.SetStartIndex(index);
    request->Record.MutableBlocks()->AddBuffers(data);

    env.Runtime->Send(
        new IEventHandle(loadActorAdapter, edge, request.release()),
        edge.NodeId());

    auto res = env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
        edge,
        false);
    UNIT_ASSERT_VALUES_EQUAL_C(
        S_OK,
        res->Get()->Record.GetError().GetCode(),
        FormatError(res->Get()->Record.GetError()));
}

TString ReadBlock(
    TEnvironmentSetup& env,
    const TActorId& loadActorAdapter,
    const TActorId& edge,
    ui64 index)
{
    auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
    request->Record.SetStartIndex(index);
    request->Record.SetBlocksCount(1);

    env.Runtime->Send(
        new IEventHandle(loadActorAdapter, edge, request.release()),
        edge.NodeId());

    auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
        edge,
        false);
    UNIT_ASSERT_VALUES_EQUAL_C(
        S_OK,
        res->Get()->Record.GetError().GetCode(),
        FormatError(res->Get()->Record.GetError()));
    UNIT_ASSERT_VALUES_EQUAL(1, res->Get()->Record.GetBlocks().BuffersSize());
    return res->Get()->Record.GetBlocks().GetBuffers(0);
}

NProto::TError DeleteVolume(TEnvironmentSetup& env, const TActorId& edge)
{
    auto request = std::make_unique<TEvService::TEvDeletePartitionRequest>();
    env.Runtime->SendToPipe(
        VolumeTabletId,
        edge,
        request.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());

    auto res =
        env.WaitForEdgeActorEvent<TEvService::TEvDeletePartitionResponse>(
            edge,
            false);
    UNIT_ASSERT(res);
    return res->Get()->GetError();
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeEndToEndTest)
{
    Y_UNIT_TEST(ShouldAllocateStartVhostAndServeIo)
    {
        const TString diskId = "volume-e2e-io";
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto scopedService = SetupStorage(env);
        WaitForTabletBoot(env);
        ConfigureVolume(env, diskId);

        UNIT_ASSERT_C(NFs::Exists(SocketPath(diskId)), SocketPath(diskId));

        const TActorId edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        const auto loadActor = GetLoadActorAdapterActorId(env, edge);

        const TString payload(DefaultBlockSize, 'A');
        WriteBlock(env, loadActor, edge, 0, payload);
        UNIT_ASSERT_VALUES_EQUAL(payload, ReadBlock(env, loadActor, edge, 0));
    }

    Y_UNIT_TEST(ShouldKeepDataAndMetadataAfterRestart)
    {
        const TString diskId = "volume-e2e-restart";
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto scopedService = SetupStorage(env);
        WaitForTabletBoot(env);
        ConfigureVolume(env, diskId);

        TActorId edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        auto loadActor = GetLoadActorAdapterActorId(env, edge);
        const TString payload(DefaultBlockSize, 'B');
        WriteBlock(env, loadActor, edge, 1, payload);

        scopedService.reset();
        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(1));
        scopedService = std::make_unique<TScopedNbsService>(CreateNbsConfig());
        WaitForTabletBoot(env);
        env.Sim(TDuration::Seconds(10));

        edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        auto ready = std::make_unique<TNbs1Volume::TEvWaitReadyRequest>();
        ready->Record.SetDiskId(diskId);
        env.Runtime->SendToPipe(
            VolumeTabletId,
            edge,
            ready.release(),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());
        auto readyResponse =
            env.WaitForEdgeActorEvent<TNbs1Volume::TEvWaitReadyResponse>(
                edge,
                false);
        UNIT_ASSERT(readyResponse);
        UNIT_ASSERT_VALUES_EQUAL(
            S_OK,
            readyResponse->Get()->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            diskId,
            readyResponse->Get()->Record.GetVolume().GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            DefaultVolumeBlockCount,
            readyResponse->Get()->Record.GetVolume().GetBlocksCount());

        loadActor = GetLoadActorAdapterActorId(env, edge);
        UNIT_ASSERT_VALUES_EQUAL(payload, ReadBlock(env, loadActor, edge, 1));
        UNIT_ASSERT_C(NFs::Exists(SocketPath(diskId)), SocketPath(diskId));
    }

    Y_UNIT_TEST(ShouldRenderMonitoringPage)
    {
        const TString diskId = "volume-e2e-mon";
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto scopedService = SetupStorage(env);
        WaitForTabletBoot(env);
        ConfigureVolume(env, diskId);

        const TActorId edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        env.Runtime->SendToPipe(
            VolumeTabletId,
            edge,
            new NActors::NMon::TEvRemoteHttpInfo(
                "/app?TabletID=" + ToString(VolumeTabletId)),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());

        auto response =
            env.WaitForEdgeActorEvent<NActors::NMon::TEvRemoteHttpInfoRes>(
                edge);
        UNIT_ASSERT(response);
        UNIT_ASSERT(!response->Get()->Html.empty());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Html, "<h3>Overview</h3>");
        UNIT_ASSERT_STRING_CONTAINS(
            response->Get()->Html,
            TStringBuilder() << "<td>TabletId</td><td>" << VolumeTabletId);
    }

    Y_UNIT_TEST(ShouldDeleteAndRejectAddClientDuringDelete)
    {
        const TString diskId = "volume-e2e-delete";
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto scopedService = SetupStorage(env);
        WaitForTabletBoot(env);
        ConfigureVolume(env, diskId);

        const TActorId edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        const auto deleted = DeleteVolume(env, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(0u, deleted.GetCode(), FormatError(deleted));

        auto add = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
        add->Record.SetDiskId(diskId);
        add->Record.MutableHeaders()->SetClientId("client");
        env.Runtime->SendToPipe(
            VolumeTabletId,
            edge,
            add.release(),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());
        auto addResponse =
            env.WaitForEdgeActorEvent<TNbs1Volume::TEvAddClientResponse>(
                edge,
                false);
        UNIT_ASSERT(addResponse);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            addResponse->Get()->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "volume is being deleted",
            addResponse->Get()->GetError().GetMessage());

        auto stat = std::make_unique<TNbs1Service::TEvStatVolumeRequest>();
        stat->Record.SetDiskId(diskId);
        env.Runtime->SendToPipe(
            VolumeTabletId,
            edge,
            stat.release(),
            42,
            TTestActorSystem::GetPipeConfigWithRetries());
        auto statResponse =
            env.WaitForEdgeActorEvent<TNbs1Service::TEvStatVolumeResponse>(
                edge,
                false);
        UNIT_ASSERT(statResponse);
        UNIT_ASSERT_VALUES_EQUAL(42u, statResponse->Cookie);
        UNIT_ASSERT_VALUES_EQUAL(
            E_REJECTED,
            statResponse->Get()->GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "volume is being deleted",
            statResponse->Get()->GetError().GetMessage());
    }
}

}   // namespace NYdb::NBS::NStorage
