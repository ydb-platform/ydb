#include <ydb/core/nbs/cloud/blockstore/bootstrap/bootstrap.h>
#include <ydb/core/nbs/cloud/blockstore/bootstrap/nbs_service.h>
#include <ydb/core/nbs/cloud/blockstore/config/protos/storage.pb.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/volume/volume_actor.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/disable_copy.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/volume.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>
#include <util/system/hostname.h>

#include <array>

namespace NYdb::NBS::NStorage {

using namespace NActors;
using namespace NKikimr;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TNbs1Volume = NNbs1CompatApi::NBlockStore::TEvVolume;
using TNbs1Service = NNbs1CompatApi::NBlockStore::TEvService;

namespace NCompatProto = NNbs1CompatApi::NBlockStore::NProto;

constexpr auto DirectMediaKind =
    NNbs1CompatApi::NProto::STORAGE_MEDIA_SSD_DIRECT_MIRROR3OF5_GROUP;

struct TScopedNbsService: TDisableCopyMove
{
    TScopedNbsService()
    {
        NKikimrConfig::TNbsConfig nbsConfig;
        auto* storageConfig = nbsConfig.MutableNbsStorageConfig();
        storageConfig->SetDDiskPoolName("ddp1");
        storageConfig->SetPersistentBufferDDiskPoolName("ddp1");
        NBlockStore::CreateNbsService(nbsConfig);
        NBlockStore::StartNbsService();
    }

    ~TScopedNbsService()
    {
        NBlockStore::StopNbsService();
    }
};

// Boots a volume tablet and applies its config.
class TVolumeTestEnv
{
public:
    static constexpr ui64 VolumeTabletId = MakeTabletID(false, 1);

    TVolumeTestEnv()
    {
        SetupTabletServices(Runtime);
        Runtime.SetLogPriority(NKikimrServices::NBS_VOLUME, NLog::PRI_DEBUG);
        Runtime.SetLogPriority(NKikimrServices::NBS_PARTITION, NLog::PRI_DEBUG);

        CreateTestBootstrapper(
            Runtime,
            CreateTestTabletInfo(
                VolumeTabletId,
                TTabletTypes::BlockStoreVolumeDirect),
            [](const TActorId& tablet, TTabletStorageInfo* info) -> IActor*
            { return new TVolumeActor(tablet, info); });

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvTablet::EvBoot, 1);
        options.FinalEvents.emplace_back(TEvTablet::EvTabletActive, 1);
        Runtime.DispatchEvents(options);
    }

    // Sends UpdateVolumeConfig to the volume as SchemeShard would.
    TActorId SendUpdate(ui64 txId)
    {
        const TActorId edge = Runtime.AllocateEdgeActor();

        auto request = std::make_unique<TEvBlockStore::TEvUpdateVolumeConfig>();
        request->Record.SetTxId(txId);

        auto* config = request->Record.MutableVolumeConfig();
        config->SetDiskId("test-volume");
        config->SetBlockSize(4096);
        config->SetStorageMediaKind(static_cast<ui32>(DirectMediaKind));
        config->AddPartitions()->SetBlockCount(1024);

        Runtime.SendToPipe(VolumeTabletId, edge, request.release());
        return edge;
    }

    NKikimrBlockStore::TUpdateVolumeConfigResponse GrabResponse(
        const TActorId& edge)
    {
        auto response =
            Runtime.GrabEdgeEvent<TEvBlockStore::TEvUpdateVolumeConfigResponse>(
                edge);
        UNIT_ASSERT(response);
        return response->Get()->Record;
    }

    // The OK reply can arrive before the store transaction publishes the
    // config. Wait until StatVolume sees the loaded disk.
    void ConfigureVolume()
    {
        const auto response = GrabResponse(SendUpdate(1));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(response.GetOrigin(), VolumeTabletId);

        WaitUntilReady();
    }

    auto WaitReady()
    {
        auto request = std::make_unique<TNbs1Volume::TEvWaitReadyRequest>();
        request->Record.SetDiskId("test-volume");

        const auto edge = Runtime.AllocateEdgeActor();
        Runtime.SendToPipe(VolumeTabletId, edge, request.release());
        auto response =
            Runtime.GrabEdgeEvent<TNbs1Volume::TEvWaitReadyResponse>(edge);
        UNIT_ASSERT(response);

        return response->Get()->Record;
    }

    void WaitUntilReady()
    {
        for (ui32 attempt = 0; attempt < 50; ++attempt) {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([](IEventHandle&)
                                             { return false; });
            Runtime.DispatchEvents(options, TDuration::MilliSeconds(100));
            if (WaitReady().GetError().GetCode() == S_OK) {
                return;
            }
        }
        UNIT_FAIL("volume config was not applied");
    }

    TScopedNbsService Nbs;
    TTestBasicRuntime Runtime;
};

////////////////////////////////////////////////////////////////////////////////

template <typename TResponse, typename TRequest>
auto SendVolumeRequest(
    TVolumeTestEnv& env,
    const TActorId& edge,
    const TActorId& pipe,
    std::unique_ptr<TRequest> request)
{
    env.Runtime.SendToPipe(pipe, edge, request.release(), 0, 42);
    auto response = env.Runtime.GrabEdgeEvent<TResponse>(edge);
    UNIT_ASSERT(response);
    UNIT_ASSERT_VALUES_EQUAL(42u, response->Cookie);

    return response->Get()->Record;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVolumeTest)
{
    Y_UNIT_TEST(ShouldAnswerStatVolume)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        auto request = std::make_unique<TNbs1Service::TEvStatVolumeRequest>();
        request->Record.SetDiskId("test-volume");
        request->Record.SetNoPartition(true);

        const auto response =
            SendVolumeRequest<TNbs1Service::TEvStatVolumeResponse>(
                env,
                edge,
                pipe,
                std::move(request));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "test-volume",
            response.GetVolume().GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(4096u, response.GetVolume().GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(1024u, response.GetVolume().GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1u, response.GetVolume().GetPartitionsCount());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(DirectMediaKind),
            static_cast<ui32>(response.GetVolume().GetStorageMediaKind()));
        UNIT_ASSERT_VALUES_EQUAL(0u, response.ClientsSize());
    }

    Y_UNIT_TEST(ShouldRejectStatVolumeWithInvalidDiskId)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const std::array<TString, 2> diskIds = {"", "other-volume"};

        for (const auto& diskId: diskIds) {
            auto request =
                std::make_unique<TNbs1Service::TEvStatVolumeRequest>();
            request->Record.SetDiskId(diskId);
            request->Record.SetNoPartition(true);

            const auto response =
                SendVolumeRequest<TNbs1Service::TEvStatVolumeResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(
                diskId.empty() ? E_ARGUMENT : E_NOT_FOUND,
                response.GetError().GetCode());
            UNIT_ASSERT(!response.HasVolume());
        }
    }

    Y_UNIT_TEST(ShouldKeepNewClientPipeWhenOldServiceUnmounts)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipeA = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());
        const auto pipeB = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const std::array addPipes = {pipeA, pipeA, pipeB};

        for (const auto& pipe: addPipes) {
            auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId("client");

            auto response =
                SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
            UNIT_ASSERT_VALUES_EQUAL(
                TVolumeTestEnv::VolumeTabletId,
                response.GetTabletId());
            UNIT_ASSERT_VALUES_EQUAL("client", response.GetClientId());
            UNIT_ASSERT_VALUES_EQUAL(FQDNHostName(), response.GetTabletHost());
            UNIT_ASSERT_VALUES_EQUAL(
                4096u,
                response.GetVolume().GetBlockSize());
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui32>(DirectMediaKind),
                static_cast<ui32>(response.GetVolume().GetStorageMediaKind()));
        }

        const std::array removePipes = {pipeA, pipeB};

        for (const auto& pipe: removePipes) {
            auto request =
                std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId("client");

            const auto response =
                SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());

            auto repeated =
                std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
            repeated->Record.SetDiskId("test-volume");
            repeated->Record.MutableHeaders()->SetClientId("client");

            const auto repeatResponse =
                SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(repeated));

            UNIT_ASSERT_VALUES_EQUAL(
                S_ALREADY,
                repeatResponse.GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldRejectAnotherRegisteredClient)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipeA = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());
        const auto pipeB = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const auto addClient =
            [&](const TString& clientId, const TActorId& pipe)
        {
            auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId(clientId);

            return SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                       env,
                       edge,
                       pipe,
                       std::move(request))
                .GetError()
                .GetCode();
        };

        const auto removeClient =
            [&](const TString& clientId, const TActorId& pipe)
        {
            auto request =
                std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId(clientId);

            return SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                       env,
                       edge,
                       pipe,
                       std::move(request))
                .GetError()
                .GetCode();
        };

        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeA));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeB));

        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-b", pipeB));
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, removeClient("client-b", pipeB));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, removeClient("client-a", pipeA));
        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-b", pipeA));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, removeClient("client-a", pipeB));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-b", pipeA));

        using TDisconnect = TEvTabletPipe::TEvServerDisconnected;
        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            [&](IEventHandle& ev)
            {
                return ev.GetTypeRewrite() == TDisconnect::EventType &&
                       ev.Get<TDisconnect>()->ClientId == pipeA;
            });

        env.Runtime.ClosePipe(pipeA, edge, 0);
        UNIT_ASSERT(env.Runtime.DispatchEvents(options, TDuration::Seconds(1)));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeB));
    }

    Y_UNIT_TEST(ShouldPreemptRegisteredClientByGreaterMountSeqNumber)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipeA = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());
        const auto pipeB = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const auto addClient = [&](const TString& clientId,
                                   const TActorId& pipe,
                                   ui64 mountSeqNumber)
        {
            auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId(clientId);
            request->Record.SetMountSeqNumber(mountSeqNumber);

            return SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                       env,
                       edge,
                       pipe,
                       std::move(request))
                .GetError()
                .GetCode();
        };

        const auto removeClient =
            [&](const TString& clientId, const TActorId& pipe)
        {
            auto request =
                std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId(clientId);

            return SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                       env,
                       edge,
                       pipe,
                       std::move(request))
                .GetError()
                .GetCode();
        };

        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeA, 1));
        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeA, 1));

        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-b", pipeB, 0));
        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-b", pipeB, 1));
        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-a", pipeA, 0));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-b", pipeB, 2));
        UNIT_ASSERT_VALUES_EQUAL(S_ALREADY, removeClient("client-a", pipeA));
        UNIT_ASSERT_VALUES_EQUAL(
            E_BS_MOUNT_CONFLICT,
            addClient("client-a", pipeA, 1));

        using TDisconnect = TEvTabletPipe::TEvServerDisconnected;
        TDispatchOptions options;
        options.FinalEvents.emplace_back(
            [&](IEventHandle& ev)
            {
                return ev.GetTypeRewrite() == TDisconnect::EventType &&
                       ev.Get<TDisconnect>()->ClientId == pipeB;
            });

        // The preempted client's pipe must not keep the new registration.
        env.Runtime.ClosePipe(pipeB, edge, 0);
        UNIT_ASSERT(env.Runtime.DispatchEvents(options, TDuration::Seconds(1)));

        UNIT_ASSERT_VALUES_EQUAL(S_OK, addClient("client-a", pipeA, 0));
    }

    Y_UNIT_TEST(ShouldRejectUnsupportedMountParameters)
    {
        TVector<NCompatProto::TAddClientRequest> invalid;
        constexpr std::array unsupportedAccessModes = {
            NCompatProto::VOLUME_ACCESS_READ_ONLY,
            NCompatProto::VOLUME_ACCESS_REPAIR,
            NCompatProto::VOLUME_ACCESS_USER_READ_ONLY,
            static_cast<NCompatProto::EVolumeAccessMode>(42),
        };

        for (const auto accessMode: unsupportedAccessModes) {
            invalid.emplace_back().SetVolumeAccessMode(accessMode);
        }

        invalid.emplace_back().SetVolumeMountMode(
            static_cast<NCompatProto::EVolumeMountMode>(42));
        invalid.emplace_back().SetFillSeqNumber(1);
        invalid.emplace_back().SetFillGeneration(1);
        invalid.emplace_back().SetMountFlags(1);
        invalid.emplace_back().SetThrottlingDisabled(true);

        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto registeredPipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());
        const auto rejectedPipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        constexpr std::array clientStates = {false, true};
        const std::array pipesToCheck = {rejectedPipe, registeredPipe};

        for (const auto& record: invalid) {
            for (const bool hasClient: clientStates) {
                if (hasClient) {
                    auto request =
                        std::make_unique<TNbs1Volume::TEvAddClientRequest>();
                    request->Record.SetDiskId("test-volume");
                    request->Record.MutableHeaders()->SetClientId("client");

                    const auto response =
                        SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                            env,
                            edge,
                            registeredPipe,
                            std::move(request));

                    UNIT_ASSERT_VALUES_EQUAL(
                        S_OK,
                        response.GetError().GetCode());
                }

                auto request =
                    std::make_unique<TNbs1Volume::TEvAddClientRequest>();
                request->Record = record;
                request->Record.SetDiskId("test-volume");
                request->Record.MutableHeaders()->SetClientId("client");

                const auto response =
                    SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                        env,
                        edge,
                        rejectedPipe,
                        std::move(request));

                UNIT_ASSERT_VALUES_EQUAL(
                    E_NOT_IMPLEMENTED,
                    response.GetError().GetCode());

                for (const auto& pipe: pipesToCheck) {
                    auto remove =
                        std::make_unique<TNbs1Volume::TEvRemoveClientRequest>();
                    remove->Record.SetDiskId("test-volume");
                    remove->Record.MutableHeaders()->SetClientId("client");

                    const auto removed =
                        SendVolumeRequest<TNbs1Volume::TEvRemoveClientResponse>(
                            env,
                            edge,
                            pipe,
                            std::move(remove));

                    UNIT_ASSERT_VALUES_EQUAL(
                        hasClient && pipe == registeredPipe ? S_OK : S_ALREADY,
                        removed.GetError().GetCode());
                }
            }
        }
    }

    Y_UNIT_TEST(ShouldAcceptSupportedMountModes)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        constexpr std::array mountModes = {
            NCompatProto::VOLUME_MOUNT_LOCAL,
            NCompatProto::VOLUME_MOUNT_REMOTE,
        };

        for (const auto mountMode: mountModes) {
            auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
            request->Record.SetDiskId("test-volume");
            request->Record.MutableHeaders()->SetClientId("client");
            request->Record.SetVolumeAccessMode(
                NCompatProto::VOLUME_ACCESS_READ_WRITE);
            request->Record.SetVolumeMountMode(mountMode);

            const auto response =
                SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                    env,
                    edge,
                    pipe,
                    std::move(request));

            UNIT_ASSERT_VALUES_EQUAL(S_OK, response.GetError().GetCode());
        }
    }

    Y_UNIT_TEST(ShouldRejectMissingClientAndWrongDisk)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        auto request = std::make_unique<TNbs1Volume::TEvAddClientRequest>();
        request->Record.SetDiskId("test-volume");

        const auto missing =
            SendVolumeRequest<TNbs1Volume::TEvAddClientResponse>(
                env,
                edge,
                pipe,
                std::move(request));

        UNIT_ASSERT_VALUES_EQUAL(E_ARGUMENT, missing.GetError().GetCode());

        auto ready = std::make_unique<TNbs1Volume::TEvWaitReadyRequest>();
        ready->Record.SetDiskId("other-volume");

        const auto wrong = SendVolumeRequest<TNbs1Volume::TEvWaitReadyResponse>(
            env,
            edge,
            pipe,
            std::move(ready));

        UNIT_ASSERT_VALUES_EQUAL(E_NOT_FOUND, wrong.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldExplicitlyRejectUnimplementedTabletIo)
    {
        TVolumeTestEnv env;

        const auto edge = env.Runtime.AllocateEdgeActor();
        const auto pipe = env.Runtime.ConnectToPipe(
            TVolumeTestEnv::VolumeTabletId,
            edge,
            0,
            NTabletPipe::TClientConfig());

        const auto read =
            SendVolumeRequest<TNbs1Service::TEvReadBlocksResponse>(
                env,
                edge,
                pipe,
                std::make_unique<TNbs1Service::TEvReadBlocksRequest>());
        const auto write =
            SendVolumeRequest<TNbs1Service::TEvWriteBlocksResponse>(
                env,
                edge,
                pipe,
                std::make_unique<TNbs1Service::TEvWriteBlocksRequest>());
        const auto zero =
            SendVolumeRequest<TNbs1Service::TEvZeroBlocksResponse>(
                env,
                edge,
                pipe,
                std::make_unique<TNbs1Service::TEvZeroBlocksRequest>());

        UNIT_ASSERT_VALUES_EQUAL(E_NOT_IMPLEMENTED, read.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_IMPLEMENTED, write.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(E_NOT_IMPLEMENTED, zero.GetError().GetCode());
    }

    Y_UNIT_TEST(ShouldApplyUpdateVolumeConfig)
    {
        TVolumeTestEnv env;

        const TActorId edge = env.SendUpdate(1);
        const auto response = env.GrabResponse(edge);

        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(response.GetStatus()),
            static_cast<int>(NKikimrBlockStore::OK));
        UNIT_ASSERT_VALUES_EQUAL(response.GetTxId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetOrigin(),
            TVolumeTestEnv::VolumeTabletId);
    }

    Y_UNIT_TEST(ShouldKeepVolumeConfigAcrossRestart)
    {
        TVolumeTestEnv env;
        env.ConfigureVolume();

        const auto edge = env.Runtime.AllocateEdgeActor();
        RebootTablet(env.Runtime, TVolumeTestEnv::VolumeTabletId, edge);

        env.WaitUntilReady();

        const auto ready = env.WaitReady();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, ready.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL("test-volume", ready.GetVolume().GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(4096u, ready.GetVolume().GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(1024u, ready.GetVolume().GetBlocksCount());
    }
}

}   // namespace NYdb::NBS::NStorage
