#include <ydb/core/nbs/cloud/blockstore/bootstrap/bootstrap.h>
#include <ydb/core/nbs/cloud/blockstore/bootstrap/nbs_service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/nbs_frontend/blockstore_facade.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/fast_path_service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/region_geometry.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/region.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct_tablet/partition_cleanup_actor.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct_tablet/partition_direct_actor.h>

#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/logging.h>

#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/service.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <ydb/library/actors/core/mon.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

#include <set>
#include <stdexcept>

using namespace NKikimr;

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 DefaultVolumeBlockCount = 32768;
constexpr auto DirectMediaKind =
    NProto::STORAGE_MEDIA_SSD_DIRECT_MIRROR3OF5_GROUP;
const TString FrontendTestClientId = "frontend-test";
constexpr ui64 DefaultStripeSize = 512_KB;
constexpr ui64 DefaultVChunkSize = MaxVChunkSize;
const TString DDiskPoolName = "ddp1";
const TString PersistentBufferDDiskPoolName = "ddp1";
const ui64 PartitionTabletId = MakeTabletID(1, 0, 1);

////////////////////////////////////////////////////////////////////////////////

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

////////////////////////////////////////////////////////////////////////////////

[[nodiscard]] NKikimrConfig::TNbsConfig CreateNbsConfig(
    EWriteMode writeMode,
    TDuration writeHedgingDelay = TDuration::Seconds(1),
    ui64 pbufferCleanupLsnStep = 0,
    ui32 syncRequestsBatchSize = 0,
    ui32 maxInflightWritesForDirectWrite = 0)
{
    NKikimrConfig::TNbsConfig nbsConfig;
    auto* storageConfig = nbsConfig.MutableNbsStorageConfig();
    storageConfig->SetDDiskPoolName(DDiskPoolName);
    storageConfig->SetPersistentBufferDDiskPoolName(
        PersistentBufferDDiskPoolName);
    storageConfig->SetWriteMode(GetProtoWriteMode(writeMode));
    storageConfig->SetVChunkSize(DefaultVChunkSize);
    storageConfig->SetStripeSize(DefaultStripeSize);
    storageConfig->SetWriteHedgingDelay(writeHedgingDelay.MicroSeconds());
    storageConfig->SetPBufferCleanupLsnStep(pbufferCleanupLsnStep);
    if (syncRequestsBatchSize) {
        storageConfig->SetSyncRequestsBatchSize(syncRequestsBatchSize);
    }
    // Explicit 0 disables adaptive DirectWrite so tests that pin WriteMode
    // keep seeing that mode at iodepth 1.
    storageConfig->MutableOracleConfig()->SetMaxInflightWritesForDirectWrite(
        maxInflightWritesForDirectWrite);

    return nbsConfig;
}

////////////////////////////////////////////////////////////////////////////////

void DefineDDiskPool(TEnvironmentSetup& env, const TString& name)
{
    NKikimrBlobStorage::TConfigRequest request;
    auto* cmd = request.AddCommand()->MutableDefineDDiskPool();
    cmd->SetBoxId(1);
    cmd->SetName(name);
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

void SetupDefaultPools(TEnvironmentSetup& env)
{
    env.CreateBoxAndPool();
    env.Sim(TDuration::Seconds(30));
    DefineDDiskPool(env, DDiskPoolName);
}

[[nodiscard]] std::unique_ptr<TScopedNbsService> SetupStorageWithFrontend(
    TEnvironmentSetup& env)
{
    SetupDefaultPools(env);

    auto config = CreateNbsConfig(EWriteMode::DirectWrite);
    config.MutableNbsFrontendConfig()->SetEnabled(true);
    return std::make_unique<TScopedNbsService>(config);
}

[[nodiscard]] std::unique_ptr<TScopedNbsService> SetupStorage(
    TEnvironmentSetup& env,
    EWriteMode writeMode,
    TDuration writeHedgingDelay = TDuration::Seconds(1),
    ui64 pbufferCleanupLsnStep = 0,
    ui32 syncRequestsBatchSize = 0,
    ui32 maxInflightWritesForDirectWrite = 0)
{
    SetupDefaultPools(env);

    // Setup NBS service with storage config
    return std::make_unique<TScopedNbsService>(CreateNbsConfig(
        writeMode,
        writeHedgingDelay,
        pbufferCleanupLsnStep,
        syncRequestsBatchSize,
        maxInflightWritesForDirectWrite));
}

NKikimrBlockStore::TVolumeConfig CreateVolumeConfig(
    ui64 blockCount,
    ui32 blockSize = DefaultBlockSize)
{
    NKikimrBlockStore::TVolumeConfig volumeConfig;
    volumeConfig.SetDiskId("test-volume");
    volumeConfig.SetBlockSize(blockSize);
    volumeConfig.SetStoragePoolName(DDiskPoolName);
    auto* partition = volumeConfig.AddPartitions();
    partition->SetBlockCount(blockCount);
    return volumeConfig;
}

TActorId WaitForTabletBoot(TEnvironmentSetup& env)
{
    // Create tablet like in SetupTablet()
    const TActorId bootstrapperId = env.Runtime->CreateTestBootstrapper(
        TTestActorSystem::CreateTestTabletInfo(
            PartitionTabletId,
            TTabletTypes::Unknown,
            env.Settings.Erasure.GetErasure(),
            env.GroupId,
            3),   // NumChannels
        [](const TActorId& tablet, TTabletStorageInfo* info) -> IActor*
        { return new TPartitionActor(tablet, info); },
        env.Settings.ControllerNodeId);

    // Wait for tablet to boot
    bool working = true;
    env.Runtime->Sim(
        [&] { return working; },
        [&](IEventHandle& event)
        { working = event.GetTypeRewrite() != TEvTablet::EvBoot; });

    return bootstrapperId;
}

ui64 CreatePartitionTablet(
    TEnvironmentSetup& env,
    ui64 blockCount = DefaultVolumeBlockCount,
    ui32 blockSize = DefaultBlockSize,
    TActorId* outBootstrapperId = nullptr)
{
    const TActorId createdBootstrapperId = WaitForTabletBoot(env);
    if (outBootstrapperId) {
        *outBootstrapperId = createdBootstrapperId;
    }

    // Send volume config update
    auto volumeConfig = CreateVolumeConfig(blockCount, blockSize);
    auto updateEvent =
        std::make_unique<NKikimr::TEvBlockStore::TEvUpdateVolumeConfig>();
    updateEvent->Record.MutableVolumeConfig()->CopyFrom(volumeConfig);
    updateEvent->Record.SetTxId(1);

    const TActorId& edge = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    env.Runtime->SendToPipe(
        PartitionTabletId,
        edge,
        updateEvent.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());

    // Wait for response
    auto response = env.WaitForEdgeActorEvent<
        NKikimr::TEvBlockStore::TEvUpdateVolumeConfigResponse>(edge);
    UNIT_ASSERT(response->Get()->Record.GetStatus() == NKikimrBlockStore::OK);

    // Wait for partition to allocate DDisk group
    env.Sim(TDuration::Seconds(10));

    return PartitionTabletId;
}

// Sends UpdateVolumeConfig to the partition tablet and returns the response.
NKikimrBlockStore::TUpdateVolumeConfigResponse SendUpdateVolumeConfig(
    TEnvironmentSetup& env,
    const NKikimrBlockStore::TVolumeConfig& volumeConfig,
    ui64 txId)
{
    auto updateEvent =
        std::make_unique<NKikimr::TEvBlockStore::TEvUpdateVolumeConfig>();
    updateEvent->Record.MutableVolumeConfig()->CopyFrom(volumeConfig);
    updateEvent->Record.SetTxId(txId);

    const TActorId& edge = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    env.Runtime->SendToPipe(
        PartitionTabletId,
        edge,
        updateEvent.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());

    auto response = env.WaitForEdgeActorEvent<
        NKikimr::TEvBlockStore::TEvUpdateVolumeConfigResponse>(edge);
    UNIT_ASSERT(response);
    return response->Get()->Record;
}

auto MountVolumeViaFrontend(TEnvironmentSetup& env, const TString& diskId)
{
    auto request = std::make_shared<
        NNbs1CompatApi::NBlockStore::NProto::TMountVolumeRequest>();
    request->SetDiskId(diskId);
    request->MutableHeaders()->SetClientId(FrontendTestClientId);

    auto future = GetNbsService()->BlockStoreFacade->MountVolume(
        MakeIntrusive<TCallContext>(),
        std::move(request));
    if (!future.HasValue()) {
        env.Runtime->Sim([&] { return !future.HasValue(); });
    }

    return future.GetValueSync();
}

TPersistResultFuture SendVChunkConfigUpdate(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    TVChunkConfig config,
    TDirtyMapStateProto dirtyMapState = {})
{
    auto request =
        std::make_unique<TEvPartitionDirectPrivate::TEvUpdateVChunkConfig>(
            std::move(config),
            std::move(dirtyMapState));
    auto future = request->UpdateCompleted.GetFuture();

    const TActorId sender = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);
    env.Runtime->SendToPipe(
        partitionTabletId,
        sender,
        request.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());
    env.Runtime->DestroyActor(sender);

    return future;
}

TPersistResultFuture SendVChunkConfigUpdate(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    ui32 vChunkIndex,
    size_t primaryCount = DefaultPrimaryCount)
{
    return SendVChunkConfigUpdate(
        env,
        partitionTabletId,
        TVChunkConfig::MakeDefault(
            vChunkIndex,
            DirectBlockGroupHostCount,
            primaryCount));
}

TPersistResultFuture SendDirtyMapStateUpdate(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    ui32 vChunkIndex)
{
    TDirtyMapStateProto state;

    auto request =
        std::make_unique<TEvPartitionDirectPrivate::TEvUpdateDirtyMapState>(
            vChunkIndex,
            std::move(state));
    auto future = request->UpdateCompleted.GetFuture();

    const TActorId sender = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);
    env.Runtime->SendToPipe(
        partitionTabletId,
        sender,
        request.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());
    env.Runtime->DestroyActor(sender);

    return future;
}

void PersistDDiskTouch(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    ui32 vChunkIndex)
{
    auto request =
        std::make_unique<TEvPartitionDirectPrivate::TEvSetVChunkTouched>(
            vChunkIndex);
    auto future = request->UpdateCompleted.GetFuture();

    const TActorId sender = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);
    env.Runtime->SendToPipe(
        partitionTabletId,
        sender,
        request.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());
    env.Runtime->DestroyActor(sender);

    env.Sim(TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(
        EPersistResult::Success,
        future.GetValue(TDuration::Seconds(10)));
}

NProto::TError DeletePartition(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    const TActorId& edge)
{
    auto request = std::make_unique<TEvService::TEvDeletePartitionRequest>();
    env.Runtime->SendToPipe(
        partitionTabletId,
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

using TNbs1StatVolumeResponse =
    NNbs1CompatApi::NBlockStore::TEvService::TEvStatVolumeResponse;

struct TStatVolumeReply
{
    ui64 Cookie = 0;
    NProto::TError Error;
    NNbs1CompatApi::NBlockStore::NProto::TVolume Volume;
    size_t ClientsCount = 0;
};

// Sends StatVolume with NoPartition, as nbsd does, over a pipe and waits
// for the reply.
TStatVolumeReply SendStatVolume(TEnvironmentSetup& env, ui64 cookie)
{
    auto request = std::make_unique<
        NNbs1CompatApi::NBlockStore::TEvService::TEvStatVolumeRequest>();
    request->Record.SetDiskId("test-volume");
    request->Record.SetNoPartition(true);

    const TActorId edge = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    env.Runtime->SendToPipe(
        PartitionTabletId,
        edge,
        request.release(),
        cookie,
        TTestActorSystem::GetPipeConfigWithRetries());

    auto response = env.WaitForEdgeActorEvent<TNbs1StatVolumeResponse>(edge);
    UNIT_ASSERT(response);
    return {
        .Cookie = response->Cookie,
        .Error = response->Get()->GetError(),
        .Volume = response->Get()->Record.GetVolume(),
        .ClientsCount =
            static_cast<size_t>(response->Get()->Record.ClientsSize()),
    };
}

NKikimrBlobStorage::TEvControllerAllocateDDiskBlockGroupResult
SendBscDirectBlockGroupOperation(
    TEnvironmentSetup& env,
    ui64 tabletId,
    ui64 directBlockGroupId,
    const std::function<void(
        NKikimrBlobStorage::TEvControllerAllocateDDiskBlockGroup::
            TDirectBlockGroupOperation*)>& fill)
{
    auto ev = std::make_unique<
        TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
    auto& r = ev->Record;
    r.SetDDiskPoolName(DDiskPoolName);
    r.SetPersistentBufferDDiskPoolName(PersistentBufferDDiskPoolName);
    r.SetTabletId(tabletId);
    auto* op = r.AddDirectBlockGroupOperations();
    op->SetDirectBlockGroupId(directBlockGroupId);
    fill(op);

    const TActorId edge = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);
    env.Runtime->SendToPipe(
        MakeBSControllerID(),
        edge,
        ev.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());
    auto response = env.WaitForEdgeActorEvent<
        TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult>(edge);
    UNIT_ASSERT(response);
    return response->Get()->Record;
}

void StopFastPathService(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    const TActorId& edge)
{
    auto request = std::make_unique<
        TEvPartitionDirectPrivate::TEvFastPathServiceShutdown>();
    env.Runtime->SendToPipe(
        partitionTabletId,
        edge,
        request.release(),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());

    auto res = env.WaitForEdgeActorEvent<
        TEvPartitionDirectPrivate::TEvFastPathServiceStopped>(edge, false);
    UNIT_ASSERT(res);
}

TActorId TryGetLoadActorAdapterActorId(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    const TActorId& edge)
{
    auto request =
        std::make_unique<TEvService::TEvGetLoadActorAdapterActorIdRequest>();
    env.Runtime->SendToPipe(
        partitionTabletId,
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

TActorId GetLoadActorAdapterActorId(
    TEnvironmentSetup& env,
    ui64 partitionTabletId,
    const TActorId& edge)
{
    auto loadActorAdapter =
        TryGetLoadActorAdapterActorId(env, partitionTabletId, edge);
    UNIT_ASSERT(loadActorAdapter);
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

void WriteBlockExpectFailure(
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
        new IEventHandle(
            loadActorAdapter,
            edge,
            request.release(),
            IEventHandle::FlagTrackDelivery),
        edge.NodeId());

    auto ev = env.Runtime->WaitForEdgeActorEvent({edge});
    if (ev->GetTypeRewrite() == TEvService::TEvWriteBlocksResponse::EventType) {
        const auto& error =
            ev->Get<TEvService::TEvWriteBlocksResponse>()->Record.GetError();
        UNIT_ASSERT_C(error.GetCode() != S_OK, FormatError(error));
        return;
    }

    UNIT_ASSERT_VALUES_EQUAL(
        NActors::TEvents::TEvUndelivered::EventType,
        ev->GetTypeRewrite());
}

TString DDiskKey(const NKikimrBlobStorage::NDDisk::TDDiskId& id)
{
    return TStringBuilder() << id.GetNodeId() << ":" << id.GetPDiskId() << ":"
                            << id.GetDDiskSlotId();
}

ui32 UniqueDDiskCount(const TVector<NKikimrBlobStorage::NDDisk::TDDiskId>& ids)
{
    THashSet<TString> keys;
    for (const auto& id: ids) {
        keys.insert(DDiskKey(id));
    }
    return keys.size();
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

// Restarts the node hosting the tablet (recreating the NBS service with
// the given config) and waits for the tablet to boot and replay.
void RestartTabletNode(
    TEnvironmentSetup& env,
    std::unique_ptr<TScopedNbsService>& scopedService,
    const NKikimrConfig::TNbsConfig& nbsConfig)
{
    scopedService.reset();
    env.RestartNode(env.Settings.ControllerNodeId);
    env.Sim(TDuration::Seconds(1));
    scopedService = std::make_unique<TScopedNbsService>(nbsConfig);
    WaitForTabletBoot(env);
    env.Sim(TDuration::Seconds(10));
}

void SendAddHostToDBG(
    TEnvironmentSetup& env,
    ui64 partition,
    size_t dbgId,
    ui32 dbgConnectionsConfigGeneration)
{
    const TActorId sender = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);
    env.Runtime->SendToPipe(
        partition,
        sender,
        new TEvPartitionDirectPrivate::TEvAddHostToDBG(
            dbgId,
            dbgConnectionsConfigGeneration),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());
    env.Runtime->DestroyActor(sender);
}

void SendRemoveHostFromDBG(
    TEnvironmentSetup& env,
    ui64 partition,
    size_t dbgId,
    size_t hostIndex,
    ui32 dbgConnectionsConfigGeneration)
{
    const TActorId sender = env.Runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);
    env.Runtime->SendToPipe(
        partition,
        sender,
        new TEvPartitionDirectPrivate::TEvRemoveHostFromDBG(
            dbgId,
            hostIndex,
            dbgConnectionsConfigGeneration),
        0,
        TTestActorSystem::GetPipeConfigWithRetries());
    env.Runtime->DestroyActor(sender);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

namespace {

void BasicWriteRead(EWriteMode writeMode)
{
    TEnvironmentSetup env{{
        .NodeCount = 8,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
    }};
    auto& runtime = env.Runtime;
    runtime->SetLogPriority(
        NKikimrServices::NBS_PARTITION,
        NActors::NLog::PRI_DEBUG);

    auto scopedService = SetupStorage(env, writeMode);

    auto partition = CreatePartitionTablet(env);

    const TActorId& edge = runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    auto loadActorAdapter = GetLoadActorAdapterActorId(env, partition, edge);

    // Read not written block
    {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(0);
        request->Record.SetBlocksCount(1);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
            edge,
            false);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            res->Get()->Record.GetError().GetCode(),
            FormatError(res->Get()->Record.GetError()));
        UNIT_ASSERT(res->Get()->Record.MutableBlocks()->BuffersSize() == 1);
        UNIT_ASSERT(
            res->Get()->Record.MutableBlocks()->GetBuffers(0) ==
            TString(4096, 0));
    }

    auto syncRequestsCount = 0;
    runtime->FilterFunction =
        [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
    {
        if (ev->GetTypeRewrite() == NDDisk::TEvSync::EventType) {
            if (syncRequestsCount++ < 3) {
                runtime->Schedule(
                    TDuration::Seconds(10),
                    ev.release(),
                    nullptr,
                    nodeId);

                return false;
            }
        }

        return true;
    };

    auto expectedData = TString(1024, 'A') + TString(1024, 'B') +
                        TString(1024, 'C') + TString(1024, 'D');
    {
        auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
        request->Record.SetStartIndex(1);
        request->Record.MutableBlocks()->AddBuffers(expectedData);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res =
            env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                edge,
                false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
    }

    // Read written block from persistent buffer
    {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(1);
        request->Record.SetBlocksCount(1);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
            edge,
            false);
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            res->Get()->Record.GetError().GetCode(),
            FormatError(res->Get()->Record.GetError()));
        UNIT_ASSERT_VALUES_EQUAL(
            1,
            res->Get()->Record.GetBlocks().BuffersSize());
        UNIT_ASSERT_VALUES_EQUAL(
            res->Get()->Record.GetBlocks().GetBuffers(0),
            expectedData);
    }

    // Read not written block
    {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(0);
        request->Record.SetBlocksCount(1);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
            edge,
            false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
        UNIT_ASSERT(res->Get()->Record.MutableBlocks()->BuffersSize() == 1);
        UNIT_ASSERT(
            res->Get()->Record.MutableBlocks()->GetBuffers(0) ==
            TString(4096, 0));
    }

    env.Sim(TDuration::Seconds(60));

    // Read written block from ddisk
    {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(1);
        request->Record.SetBlocksCount(1);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
            edge,
            false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
        UNIT_ASSERT(res->Get()->Record.MutableBlocks()->BuffersSize() == 1);
        UNIT_ASSERT_VALUES_EQUAL(
            res->Get()->Record.MutableBlocks()->GetBuffers(0),
            expectedData);
    }

    StopFastPathService(env, partition, edge);
}

void ShouldWriteAndReadBlocksInDifferentRegions(
    EWriteMode writeMode,
    ui32 blockSize = DefaultBlockSize)
{
    TEnvironmentSetup env{{
        .NodeCount = 8,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
    }};
    auto& runtime = env.Runtime;
    runtime->SetLogPriority(
        NKikimrServices::NBS_PARTITION,
        NActors::NLog::PRI_DEBUG);

    auto scopedService = SetupStorage(env, writeMode);

    const ui64 blocksPerRegion = GetRegionBlockCount(blockSize, MaxVChunkSize);
    const ui64 blockCount = 3 * blocksPerRegion;
    auto partition = CreatePartitionTablet(env, blockCount, blockSize);

    const TActorId& edge = runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    auto loadActorAdapter = GetLoadActorAdapterActorId(env, partition, edge);

    // Write one block at the start of each of 3 regions
    const ui64 regionBlockIndices[] = {
        0,
        blocksPerRegion,
        2 * blocksPerRegion,
    };
    TString expectedData[3] = {
        NUnitTest::RandomString(blockSize, 1),
        NUnitTest::RandomString(blockSize, 2),
        NUnitTest::RandomString(blockSize, 3),
    };

    for (int i = 0; i < 3; ++i) {
        auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
        request->Record.SetStartIndex(regionBlockIndices[i]);
        request->Record.MutableBlocks()->AddBuffers(expectedData[i]);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res =
            env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                edge,
                false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
    }

    // Wait for sync and erase
    env.Sim(TDuration::Seconds(10));

    // Read back each block and verify
    for (int i = 0; i < 3; ++i) {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(regionBlockIndices[i]);
        request->Record.SetBlocksCount(1);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
            edge,
            false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
        UNIT_ASSERT(res->Get()->Record.MutableBlocks()->BuffersSize() == 1);
        UNIT_ASSERT_VALUES_EQUAL(
            res->Get()->Record.MutableBlocks()->GetBuffers(0),
            expectedData[i]);
    }
}

void RandomWrites(EWriteMode writeMode)
{
    TEnvironmentSetup env{{
        .NodeCount = 8,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
    }};
    auto& runtime = env.Runtime;
    runtime->SetLogPriority(
        NKikimrServices::NBS_PARTITION,
        NActors::NLog::PRI_DEBUG);

    auto scopedService = SetupStorage(env, writeMode);

    const ui64 blockCount =
        3 * GetRegionBlockCount(DefaultBlockSize, MaxVChunkSize);
    auto partition = CreatePartitionTablet(env, blockCount);

    const TActorId& edge = runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    auto loadActorAdapter = GetLoadActorAdapterActorId(env, partition, edge);

    const ui32 numRandomWrites = 200;
    THashMap<ui64, TString> expectedDataByBlockIndex;
    for (ui32 i = 0; i < numRandomWrites; ++i) {
        const ui64 blockIndex = RandomNumber<ui64>(blockCount);
        TString data =
            NUnitTest::RandomString(DefaultBlockSize, RandomNumber<ui32>());
        expectedDataByBlockIndex[blockIndex] = data;

        auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
        request->Record.SetStartIndex(blockIndex);
        request->Record.MutableBlocks()->AddBuffers(std::move(data));

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res =
            env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                edge,
                false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
    }

    env.Sim(TDuration::Seconds(10));

    for (const auto& [blockIndex, expectedData]: expectedDataByBlockIndex) {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(blockIndex);
        request->Record.SetBlocksCount(1);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
            edge,
            false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
        UNIT_ASSERT(res->Get()->Record.MutableBlocks()->BuffersSize() == 1);
        UNIT_ASSERT_VALUES_EQUAL(
            res->Get()->Record.MutableBlocks()->GetBuffers(0),
            expectedData);
    }

    StopFastPathService(env, partition, edge);
}

void ShouldWriteAndReadMultipleBlocks(
    EWriteMode writeMode,
    ui32 blockSize = DefaultBlockSize)
{
    TEnvironmentSetup env{{
        .NodeCount = 8,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
    }};
    auto& runtime = env.Runtime;
    runtime->SetLogPriority(
        NKikimrServices::NBS_PARTITION,
        NActors::NLog::PRI_DEBUG);

    auto scopedService = SetupStorage(env, writeMode);

    auto partition = CreatePartitionTablet(env, 32768, blockSize);

    const TActorId& edge = runtime->AllocateEdgeActor(
        env.Settings.ControllerNodeId,
        __FILE__,
        __LINE__);

    auto loadActorAdapter = GetLoadActorAdapterActorId(env, partition, edge);

    const ui64 blocksPerStripe = DefaultStripeSize / blockSize;
    UNIT_ASSERT(blocksPerStripe > 0);

    // The load actor adapter forwards ranges to the fast path unsplit (the
    // vhost path gets a splitter in TServer::CreateWrappers), so a request
    // has to stay inside one stripe. Use the whole second stripe.
    const ui32 blocksToWrite =
        static_cast<ui32>(Min<ui64>(128, blocksPerStripe));
    TString expectedData = NUnitTest::RandomString(
        static_cast<size_t>(blockSize) * blocksToWrite,
        RandomNumber<ui32>());

    const ui64 startIndex = blocksPerStripe;
    {
        auto request = std::make_unique<TEvService::TEvWriteBlocksRequest>();
        request->Record.SetStartIndex(startIndex);
        request->Record.MutableBlocks()->AddBuffers(expectedData);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res =
            env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                edge,
                false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
    }

    env.Sim(TDuration::Seconds(10));

    {
        auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
        request->Record.SetStartIndex(startIndex);
        request->Record.SetBlocksCount(blocksToWrite);

        runtime->Send(
            new IEventHandle(loadActorAdapter, edge, request.release()),
            edge.NodeId());

        auto res = env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
            edge,
            false);
        UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
        UNIT_ASSERT(res->Get()->Record.MutableBlocks()->BuffersSize() == 1);
        UNIT_ASSERT_VALUES_EQUAL(
            res->Get()->Record.MutableBlocks()->GetBuffers(0),
            expectedData);
    }

    StopFastPathService(env, partition, edge);
}

}   // namespace

Y_UNIT_TEST_SUITE(TPartitionDirectTest)
{
    Y_UNIT_TEST(ShouldRestartAfterUnhandledException)
    {
        // Inject an exception into dispatch while retaining the concrete
        // tablet's exception policy and cleanup. Only the first instance
        // throws.
        class TThrowingTablet final: public TPartitionActor
        {
        public:
            TThrowingTablet(
                const TActorId& tablet,
                TTabletStorageInfo* info,
                bool& exceptionThrown)
                : TPartitionActor(tablet, info)
                , ExceptionThrown(exceptionThrown)
            {
                Become(&TThrowingTablet::StateThrow);
            }

        private:
            void StateThrow(TAutoPtr<IEventHandle>&)
            {
                ExceptionThrown = true;
                throw std::runtime_error("tablet dispatch exception");
            }

            bool& ExceptionThrown;
        };

        TScopedNbsService service(CreateNbsConfig(EWriteMode::DirectWrite));
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        runtime.GetAppData()
            .FeatureFlags.SetEnableTabletRestartOnUnhandledExceptions(true);

        bool exceptionThrown = false;
        ui32 instances = 0;
        const ui64 tabletId = MakeTabletID(0, 0, 1);
        const TActorId bootstrapper = CreateTestBootstrapper(
            runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Unknown),
            [&](const TActorId& tablet, TTabletStorageInfo* info) -> IActor*
            {
                if (++instances == 1) {
                    return new TThrowingTablet(tablet, info, exceptionThrown);
                }
                return new TPartitionActor(tablet, info);
            });

        runtime.EnableScheduleForActor(bootstrapper);

        TDispatchOptions options;
        options.CustomFinalCondition = [&]
        {
            return instances >= 2;
        };
        runtime.DispatchEvents(options);

        UNIT_ASSERT(exceptionThrown);
        UNIT_ASSERT_VALUES_EQUAL(instances, 2);
        UNIT_ASSERT_VALUES_EQUAL(
            GetServiceCounters(runtime.GetAppData().Counters, "tablets")
                ->GetCounter("alerts_exception", true)
                ->Val(),
            1);
    }

    Y_UNIT_TEST(ShouldRevokeFrontendBackendOnActorSystemCleanup)
    {
        auto env =
            std::make_unique<TEnvironmentSetup>(TEnvironmentSetup::TSettings{
                .NodeCount = 8,
                .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            });
        auto scopedService = SetupStorageWithFrontend(*env);
        auto blockStore = GetNbsService()->BlockStoreFacade;

        auto volumeConfig = CreateVolumeConfig(DefaultVolumeBlockCount);
        volumeConfig.SetStorageMediaKind(DirectMediaKind);

        auto mount = [&]
        {
            auto request = std::make_shared<
                NNbs1CompatApi::NBlockStore::NProto::TMountVolumeRequest>();
            request->SetDiskId(volumeConfig.GetDiskId());
            request->MutableHeaders()->SetClientId(FrontendTestClientId);
            auto future = blockStore->MountVolume(
                MakeIntrusive<TCallContext>(),
                std::move(request));
            if (!future.HasValue()) {
                env->Runtime->Sim([&] { return !future.HasValue(); });
            }
            return future.GetValueSync();
        };

        WaitForTabletBoot(*env);
        UNIT_ASSERT(
            SendUpdateVolumeConfig(*env, volumeConfig, 1).GetStatus() ==
            NKikimrBlockStore::OK);
        env->Sim(TDuration::Seconds(10));
        UNIT_ASSERT(!HasError(mount()));

        // Match ydbd shutdown: close frontend/vhost, then destroy actors
        // without an explicit tablet detach. A surviving frontend must lose the
        // backend.
        StopNbsService();
        env.reset();
        blockStore->Start();
        UNIT_ASSERT_VALUES_EQUAL(mount().GetError().GetCode(), E_NOT_FOUND);
        blockStore->Stop();
    }

    Y_UNIT_TEST(ShouldPublishAndRevokeFrontendMetadata)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto scopedService = SetupStorageWithFrontend(env);

        auto volumeConfig = CreateVolumeConfig(DefaultVolumeBlockCount);
        // NBS1 encodes ssd-direct-mirror3of5-group as 10 in TVolumeConfig.
        volumeConfig.SetStorageMediaKind(10);

        auto mount = [&]
        {
            return MountVolumeViaFrontend(env, volumeConfig.GetDiskId());
        };

        UNIT_ASSERT_VALUES_EQUAL(mount().GetError().GetCode(), E_NOT_FOUND);

        WaitForTabletBoot(env);
        const auto update = SendUpdateVolumeConfig(env, volumeConfig, 1);
        UNIT_ASSERT(update.GetStatus() == NKikimrBlockStore::OK);
        env.Sim(TDuration::Seconds(10));

        const auto response = mount();
        UNIT_ASSERT(!HasError(response));
        UNIT_ASSERT(!response.GetSessionId().empty());
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetVolume().GetDiskId(),
            volumeConfig.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetVolume().GetBlockSize(),
            volumeConfig.GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(
            response.GetVolume().GetBlocksCount(),
            volumeConfig.GetPartitions(0).GetBlockCount());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(response.GetVolume().GetStorageMediaKind()),
            volumeConfig.GetStorageMediaKind());

        const auto edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        StopFastPathService(env, PartitionTabletId, edge);
        UNIT_ASSERT_VALUES_EQUAL(mount().GetError().GetCode(), E_NOT_FOUND);
    }

    Y_UNIT_TEST(ShouldSkipFrontendForUnsupportedMediaKind)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto scopedService = SetupStorageWithFrontend(env);

        // Older versions of CreatePartition stored STORAGE_MEDIA_SSD
        // for Direct disks. Such a disk must not crash the node when
        // the NBS2 frontend is enabled.
        auto volumeConfig = CreateVolumeConfig(DefaultVolumeBlockCount);
        volumeConfig.SetStorageMediaKind(NProto::STORAGE_MEDIA_SSD);
        WaitForTabletBoot(env);

        const auto update = SendUpdateVolumeConfig(env, volumeConfig, 1);
        UNIT_ASSERT(update.GetStatus() == NKikimrBlockStore::OK);
        env.Sim(TDuration::Seconds(10));

        const auto edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        UNIT_ASSERT(
            TryGetLoadActorAdapterActorId(env, PartitionTabletId, edge));

        const auto stat = SendStatVolume(env, 42);
        UNIT_ASSERT_C(!HasError(stat.Error), FormatError(stat.Error));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(stat.Volume.GetStorageMediaKind()),
            static_cast<ui32>(NNbs1CompatApi::NProto::STORAGE_MEDIA_SSD));

        const auto mount =
            MountVolumeViaFrontend(env, volumeConfig.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(mount.GetError().GetCode(), E_NOT_FOUND);

        StopFastPathService(env, PartitionTabletId, edge);
    }

    Y_UNIT_TEST(ShouldPublishDiskIdOnCreateAndRestart)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        // This environment does not install a Whiteboard actor by default.
        auto registerWhiteboard = [&]
        {
            const ui32 nodeId = env.Settings.ControllerNodeId;
            const auto edge =
                env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            env.Runtime->RegisterService(
                NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId),
                edge);
        };
        registerWhiteboard();
        TVector<TString> diskIds;
        env.Runtime->FilterFunction =
            [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            using TEvUpdate =
                NNodeWhiteboard::TEvWhiteboard::TEvTabletStateUpdate;
            if (ev->GetTypeRewrite() == TEvUpdate::EventType) {
                const auto& record = ev->Get<TEvUpdate>()->Record;
                if (record.GetTabletId() == PartitionTabletId &&
                    record.HasNbsDiskId())
                {
                    diskIds.push_back(record.GetNbsDiskId());
                    UNIT_ASSERT(!record.HasState());
                    UNIT_ASSERT(!record.HasUserState());
                }
            }
            // The edge stands in for Whiteboard: consume all its events.
            return ev->Recipient !=
                   NNodeWhiteboard::MakeNodeWhiteboardServiceId(
                       env.Settings.ControllerNodeId);
        };
        CreatePartitionTablet(env);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(diskIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(diskIds.back(), "test-volume");

        // The tablet must republish persisted identity after node restart.
        scopedService.reset();
        env.RestartNode(env.Settings.ControllerNodeId);
        registerWhiteboard();
        env.Sim(TDuration::Seconds(1));
        scopedService = std::make_unique<TScopedNbsService>(
            CreateNbsConfig(EWriteMode::DirectWrite));
        WaitForTabletBoot(env);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(diskIds.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(diskIds.back(), "test-volume");
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(MultipleInit)
    {
        {
            TEnvironmentSetup env{{
                .NodeCount = 8,
                .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            }};
            auto& runtime = env.Runtime;
            runtime->SetLogPriority(
                NKikimrServices::NBS_PARTITION,
                NActors::NLog::PRI_DEBUG);

            auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        }
        {
            TEnvironmentSetup env{{
                .NodeCount = 8,
                .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            }};
            auto& runtime = env.Runtime;
            runtime->SetLogPriority(
                NKikimrServices::NBS_PARTITION,
                NActors::NLog::PRI_DEBUG);

            auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        }
    }

    Y_UNIT_TEST(ShouldUseVolumePoolForAllocationAndCleanupAfterRestart)
    {
        using TAllocate = TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup;
        const TString volumePools[] = {"ddp2", ""};

        for (const auto& pool: volumePools) {
            TEnvironmentSetup env{{
                .NodeCount = 8,
                .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            }};
            auto service = SetupStorage(env, EWriteMode::DirectWrite);
            if (!pool.empty()) {
                DefineDDiskPool(env, pool);
            }

            auto volumeConfig = CreateVolumeConfig(DefaultVolumeBlockCount);
            volumeConfig.SetStorageMediaKind(DirectMediaKind);
            if (pool.empty()) {
                volumeConfig.ClearStoragePoolName();
            } else {
                volumeConfig.SetStoragePoolName(pool);
            }

            const auto& expectedPool = pool.empty() ? DDiskPoolName : pool;
            bool allocated = false;
            bool deallocated = false;
            env.Runtime->FilterFunction =
                [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
            {
                Y_UNUSED(nodeId);
                if (ev->GetTypeRewrite() != TAllocate::EventType) {
                    return true;
                }

                const auto& record = ev->Get<TAllocate>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(
                    record.GetDDiskPoolName(),
                    expectedPool);
                UNIT_ASSERT_VALUES_EQUAL(
                    record.GetPersistentBufferDDiskPoolName(),
                    PersistentBufferDDiskPoolName);
                allocated |= record.QueriesSize() > 0;
                deallocated |= record.DirectBlockGroupOperationsSize() > 0;
                return true;
            };

            WaitForTabletBoot(env);
            const auto update = SendUpdateVolumeConfig(env, volumeConfig, 1);
            UNIT_ASSERT(update.GetStatus() == NKikimrBlockStore::OK);
            env.Sim(TDuration::Seconds(10));
            UNIT_ASSERT(allocated);

            RestartTabletNode(
                env,
                service,
                CreateNbsConfig(EWriteMode::DirectWrite));
            const auto edge = env.Runtime->AllocateEdgeActor(
                env.Settings.ControllerNodeId,
                __FILE__,
                __LINE__);
            const auto error = DeletePartition(env, PartitionTabletId, edge);
            UNIT_ASSERT_C(!HasError(error), FormatError(error));
            UNIT_ASSERT(deallocated);
            env.Runtime->FilterFunction = {};
        }
    }

    Y_UNIT_TEST(ShouldRetryAllocationOnConfigRedeliveryAfterPoolCreation)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto service = SetupStorage(env, EWriteMode::DirectWrite);
        WaitForTabletBoot(env);

        auto volumeConfig = CreateVolumeConfig(DefaultVolumeBlockCount);
        volumeConfig.SetStorageMediaKind(DirectMediaKind);
        volumeConfig.SetStoragePoolName("ddp2");

        const auto update = SendUpdateVolumeConfig(env, volumeConfig, 1);
        UNIT_ASSERT(update.GetStatus() == NKikimrBlockStore::OK);
        env.Sim(TDuration::Seconds(10));

        const auto edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        UNIT_ASSERT(
            !TryGetLoadActorAdapterActorId(env, PartitionTabletId, edge));

        DefineDDiskPool(env, volumeConfig.GetStoragePoolName());
        const auto retry = SendUpdateVolumeConfig(env, volumeConfig, 2);
        UNIT_ASSERT(retry.GetStatus() == NKikimrBlockStore::OK);
        env.Sim(TDuration::Seconds(10));

        UNIT_ASSERT(
            TryGetLoadActorAdapterActorId(env, PartitionTabletId, edge));

        StopFastPathService(env, PartitionTabletId, edge);
    }

    Y_UNIT_TEST(ShouldCorrectlyAllocateDirectBlockGroups)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                UNIT_ASSERT_VALUES_EQUAL(msg->Record.QueriesSize(), 32);
                for (size_t i = 0; i < 32; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        msg->Record.GetQueries(i).GetDirectBlockGroupId(),
                        i);
                    UNIT_ASSERT_VALUES_EQUAL(
                        msg->Record.GetQueries(i).GetTargetNumVChunks(),
                        5);
                }
            }

            return true;
        };

        const ui64 partition = CreatePartitionTablet(
            env,
            4 * GetRegionBlockCount(DefaultBlockSize, MaxVChunkSize) + 1);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        StopFastPathService(env, partition, edge);
    }

    Y_UNIT_TEST(ShouldRequestDDiskAllocationForAddedHost)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        // The add-host allocation is the only request that uses
        // DirectBlockGroupOperations (the initial bulk allocation uses
        // Queries).
        ui32 addHostRequestCount = 0;
        ui32 addHostNumDDisks = 0;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() > 0) {
                    ++addHostRequestCount;
                    addHostNumDDisks =
                        msg->Record.GetDirectBlockGroupOperations(0)
                            .GetDefineDirectBlockGroup()
                            .GetNumDDisks();
                }
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // Drop the throwaway sender right after sending: its strict edge actor
        // would otherwise abort on the pipe notifications during the
        // free-running Sim. The payload is still delivered by the pipe client.
        const TActorId sender = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        env.Runtime->SendToPipe(
            partition,
            sender,
            new TEvPartitionDirectPrivate::TEvAddHostToDBG(0, 0),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());
        runtime->DestroyActor(sender);

        env.Sim(TDuration::Seconds(10));

        // The add persisted its intent and asked BSController to grow the group
        // to DirectBlockGroupHostCount + 1 DDisks.
        UNIT_ASSERT_VALUES_EQUAL(1u, addHostRequestCount);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(DirectBlockGroupHostCount + 1),
            addHostNumDDisks);
    }

    Y_UNIT_TEST(ShouldReplayInFlightAddHostAfterRestart)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        ui32 addHostRequestCount = 0;
        bool dropNextAddHostResult = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() > 0) {
                    ++addHostRequestCount;
                }
            }
            // Drop the first add-host result so the connection is never
            // persisted (the intent stays), forcing a replay on restart.
            if (dropNextAddHostResult &&
                type ==
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
                        EventType)
            {
                dropNextAddHostResult = false;
                return false;
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // Trigger an add whose BSController result is dropped: the intent is
        // persisted but the connection is not.
        dropNextAddHostResult = true;
        {
            const TActorId sender = runtime->AllocateEdgeActor(
                env.Settings.ControllerNodeId,
                __FILE__,
                __LINE__);
            env.Runtime->SendToPipe(
                partition,
                sender,
                new TEvPartitionDirectPrivate::TEvAddHostToDBG(0, 0),
                0,
                TTestActorSystem::GetPipeConfigWithRetries());
            runtime->DestroyActor(sender);
        }
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, addHostRequestCount);

        // Restart: the persisted intent must be replayed.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));

        // The replay re-sent the BSController allocation request.
        UNIT_ASSERT_VALUES_EQUAL(2u, addHostRequestCount);
    }

    Y_UNIT_TEST(ShouldBatchDirtyMapStateUpdates)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 partition = CreatePartitionTablet(env);

        TVector<std::unique_ptr<IEventHandle>> blockedCommits;
        THashSet<ui32> releasedCommitSteps;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() == TEvTablet::TEvCommit::EventType) {
                auto* msg = ev->Get<TEvTablet::TEvCommit>();
                if (msg->TabletID == partition &&
                    !releasedCommitSteps.contains(msg->Step))
                {
                    blockedCommits.push_back(std::move(ev));
                    return false;
                }
            }
            return true;
        };

        auto releaseCommit = [&](size_t index)
        {
            UNIT_ASSERT_C(
                index < blockedCommits.size() && blockedCommits[index],
                "commit is not blocked");
            auto* msg = blockedCommits[index]->Get<TEvTablet::TEvCommit>();
            releasedCommitSteps.insert(msg->Step);
            runtime->Send(
                std::move(blockedCommits[index]),
                env.Settings.ControllerNodeId);
        };

        auto first = SendDirtyMapStateUpdate(env, partition, 0);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1u, blockedCommits.size());
        UNIT_ASSERT(!first.HasValue());

        TVector<TPersistResultFuture> batched;
        batched.push_back(SendDirtyMapStateUpdate(env, partition, 1));
        batched.push_back(SendDirtyMapStateUpdate(env, partition, 2));
        batched.push_back(SendDirtyMapStateUpdate(env, partition, 3));
        env.Sim(TDuration::Seconds(1));

        // While the first transaction is in flight, the remaining updates do
        // not start their own transactions.
        UNIT_ASSERT_VALUES_EQUAL(1u, blockedCommits.size());
        for (const auto& future: batched) {
            UNIT_ASSERT(!future.HasValue());
        }

        releaseCommit(0);
        env.Sim(TDuration::Seconds(1));

        // All pending updates are persisted by one transaction. Its promises
        // stay unresolved until the common commit completes.
        UNIT_ASSERT_VALUES_EQUAL(2u, blockedCommits.size());
        UNIT_ASSERT(first.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(EPersistResult::Success, first.GetValue());
        for (const auto& future: batched) {
            UNIT_ASSERT(!future.HasValue());
        }

        releaseCommit(1);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(2u, blockedCommits.size());
        for (const auto& future: batched) {
            UNIT_ASSERT(future.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(
                EPersistResult::Success,
                future.GetValue());
        }

        // Completion of a batch resets the in-flight state: a later update
        // starts and completes a new transaction normally.
        auto next = SendDirtyMapStateUpdate(env, partition, 4);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(3u, blockedCommits.size());
        UNIT_ASSERT(!next.HasValue());

        releaseCommit(2);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(next.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(EPersistResult::Success, next.GetValue());

        runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(ShouldCommitVChunkTouchedBeforeFirstFlush)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(
            env,
            EWriteMode::DirectWrite,
            TDuration::Seconds(1),
            /*pbufferCleanupLsnStep=*/0,
            /*syncRequestsBatchSize=*/1);
        const ui64 partition = CreatePartitionTablet(env);
        const TActorId edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        const auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);

        bool touchedRequestReleased = false;
        bool touchedCommitObserved = false;
        size_t flushRequestCount = 0;
        size_t dirtyMapPersistRequestCount = 0;
        std::unique_ptr<IEventHandle> blockedTouchedRequest;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                    TEvPartitionDirectPrivate::TEvSetVChunkTouched::EventType &&
                !touchedRequestReleased)
            {
                UNIT_ASSERT(!blockedTouchedRequest);
                blockedTouchedRequest = std::move(ev);
                return false;
            } else if (
                type == TEvTablet::TEvCommitResult::EventType &&
                touchedRequestReleased)
            {
                const auto* msg = ev->Get<TEvTablet::TEvCommitResult>();
                if (msg->TabletID == partition) {
                    touchedCommitObserved = true;
                }
            } else if (type == NDDisk::TEvSync::EventType) {
                UNIT_ASSERT(touchedCommitObserved);
                ++flushRequestCount;
            } else if (
                type ==
                TEvPartitionDirectPrivate::TEvUpdateDirtyMapState::EventType)
            {
                UNIT_ASSERT(touchedCommitObserved);
                ++dirtyMapPersistRequestCount;
            }
            return true;
        };

        WriteBlock(
            env,
            loadActorAdapter,
            edge,
            0,
            NUnitTest::RandomString(DefaultBlockSize, 1));
        env.Sim(TDuration::Seconds(5));

        UNIT_ASSERT(blockedTouchedRequest);
        UNIT_ASSERT_VALUES_EQUAL(0, flushRequestCount);
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMapPersistRequestCount);

        touchedRequestReleased = true;
        runtime->Send(
            std::move(blockedTouchedRequest),
            env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(touchedCommitObserved);

        WriteBlock(
            env,
            loadActorAdapter,
            edge,
            1,
            NUnitTest::RandomString(DefaultBlockSize, 2));
        env.Sim(TDuration::Seconds(10));

        // Dirty-map state reflecting the write can only be produced after a
        // flush response, so observing the real flush after the touched
        // transaction commits proves the required persistence order.
        UNIT_ASSERT_C(flushRequestCount > 0, "first flush was not started");

        runtime->FilterFunction = {};
        StopFastPathService(env, partition, edge);
    }

    Y_UNIT_TEST(ShouldBatchVChunkStateUpdatesInOneQueue)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 partition = CreatePartitionTablet(env);

        TVector<std::unique_ptr<IEventHandle>> blockedCommits;
        THashSet<ui32> releasedCommitSteps;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() == TEvTablet::TEvCommit::EventType) {
                auto* msg = ev->Get<TEvTablet::TEvCommit>();
                if (msg->TabletID == partition &&
                    !releasedCommitSteps.contains(msg->Step))
                {
                    blockedCommits.push_back(std::move(ev));
                    return false;
                }
            }
            return true;
        };

        auto releaseCommit = [&](size_t index)
        {
            UNIT_ASSERT_C(
                index < blockedCommits.size() && blockedCommits[index],
                "commit is not blocked");
            auto* msg = blockedCommits[index]->Get<TEvTablet::TEvCommit>();
            releasedCommitSteps.insert(msg->Step);
            runtime->Send(
                std::move(blockedCommits[index]),
                env.Settings.ControllerNodeId);
        };

        auto first = SendVChunkConfigUpdate(env, partition, 0);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1u, blockedCommits.size());
        UNIT_ASSERT(!first.HasValue());

        TVector<TPersistResultFuture> batched;
        batched.push_back(SendDirtyMapStateUpdate(env, partition, 0));
        batched.push_back(SendVChunkConfigUpdate(env, partition, 1));
        batched.push_back(SendDirtyMapStateUpdate(env, partition, 1));
        env.Sim(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(1u, blockedCommits.size());
        for (const auto& future: batched) {
            UNIT_ASSERT(!future.HasValue());
        }

        releaseCommit(0);
        env.Sim(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(2u, blockedCommits.size());
        UNIT_ASSERT(first.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(EPersistResult::Success, first.GetValue());
        for (const auto& future: batched) {
            UNIT_ASSERT(!future.HasValue());
        }

        releaseCommit(1);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(2u, blockedCommits.size());
        for (const auto& future: batched) {
            UNIT_ASSERT(future.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(
                EPersistResult::Success,
                future.GetValue());
        }

        auto next = SendVChunkConfigUpdate(env, partition, 4);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(3u, blockedCommits.size());
        UNIT_ASSERT(!next.HasValue());

        releaseCommit(2);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(next.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(EPersistResult::Success, next.GetValue());
    }

    Y_UNIT_TEST(ShouldFailStateUpdatesWhenPartitionStops)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        TActorId bootstrapperId;
        const ui64 partition = CreatePartitionTablet(
            env,
            32768,
            DefaultBlockSize,
            &bootstrapperId);

        TVector<std::unique_ptr<IEventHandle>> blockedCommitResults;
        bool bootstrapperDeathObserved = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() == TEvTablet::TEvCommitResult::EventType) {
                auto* msg = ev->Get<TEvTablet::TEvCommitResult>();
                if (msg->TabletID == partition) {
                    blockedCommitResults.push_back(std::move(ev));
                    return false;
                }
            }

            if (ev->GetTypeRewrite() == TEvTablet::TEvTabletDead::EventType) {
                auto* msg = ev->Get<TEvTablet::TEvTabletDead>();
                if (msg->TabletID == partition &&
                    ev->GetRecipientRewrite() == bootstrapperId)
                {
                    bootstrapperDeathObserved = true;
                    return false;
                }
            }
            return true;
        };

        auto executingConfig = SendVChunkConfigUpdate(env, partition, 0);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1u, blockedCommitResults.size());

        auto pendingConfig = SendVChunkConfigUpdate(env, partition, 1);
        auto executingDirtyMap = SendDirtyMapStateUpdate(env, partition, 0);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(1u, blockedCommitResults.size());

        auto pendingDirtyMap = SendDirtyMapStateUpdate(env, partition, 1);
        env.Sim(TDuration::Seconds(1));

        UNIT_ASSERT(!executingConfig.HasValue());
        UNIT_ASSERT(!pendingConfig.HasValue());
        UNIT_ASSERT(!executingDirtyMap.HasValue());
        UNIT_ASSERT(!pendingDirtyMap.HasValue());

        const TActorId sender = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        runtime->SendToPipe(
            partition,
            sender,
            new TEvPartitionDirectPrivate::TEvPoison("test shutdown"),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());
        runtime->DestroyActor(sender);

        env.Sim(TDuration::Seconds(10));

        UNIT_ASSERT(bootstrapperDeathObserved);
        for (const auto& future:
             {executingConfig,
              pendingConfig,
              executingDirtyMap,
              pendingDirtyMap})
        {
            UNIT_ASSERT(future.HasValue());
            UNIT_ASSERT_VALUES_EQUAL(
                EPersistResult::Cancelled,
                future.GetValue());
        }
    }

    Y_UNIT_TEST(ShouldReplayInFlightRemoveHostAfterRestartWhenNotApplied)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        ui32 deleteRequestCount = 0;
        bool dropNextDeleteRequest = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                const auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() == 1 &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                            .DeleteDDisksSize() > 0)
                {
                    ++deleteRequestCount;
                    if (dropNextDeleteRequest) {
                        dropNextDeleteRequest = false;
                        return false;
                    }
                }
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // Remove host 2 of the initial five; the deletion is dropped before
        // BSController sees it, so the intent persists but nothing applies.
        dropNextDeleteRequest = true;
        SendRemoveHostFromDBG(env, partition, 0, 2, 0);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, deleteRequestCount);

        // Restart: the persisted intent re-sends the deletion, and this time
        // BSController applies it.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));

        UNIT_ASSERT_VALUES_EQUAL(2u, deleteRequestCount);
    }

    Y_UNIT_TEST(ShouldReplayInFlightRemoveHostAfterRestartWhenAlreadyApplied)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        ui32 deleteRequestCount = 0;
        bool dropNextAllocationResult = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                const auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() == 1 &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                            .DeleteDDisksSize() > 0)
                {
                    ++deleteRequestCount;
                }
            }
            if (dropNextAllocationResult &&
                type ==
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
                        EventType)
            {
                dropNextAllocationResult = false;
                return false;
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // Hosts are removed only after additions, so grow the group to seven
        // hosts first: the two removals below keep it at the default count.
        // Each add moves the group to the next generation.
        SendAddHostToDBG(env, partition, 0, 0);
        env.Sim(TDuration::Seconds(10));
        SendAddHostToDBG(env, partition, 0, 1);
        env.Sim(TDuration::Seconds(10));

        // BSController applies the deletion, but the RESULT is dropped: the
        // connections are never persisted and the intent stays.
        dropNextAllocationResult = true;
        SendRemoveHostFromDBG(env, partition, 0, 2, 2);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, deleteRequestCount);

        // Restart: the replay re-sends the deletion; BSController answers
        // NOT_FOUND (the ids are already deleted) and the removal is
        // committed from the intent.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));

        UNIT_ASSERT_VALUES_EQUAL(2u, deleteRequestCount);

        // No freeze: slot 2 is simply dead now, and removing a live slot
        // right away is accepted.
        SendRemoveHostFromDBG(env, partition, 0, 1, 3);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(3u, deleteRequestCount);

        // Both intents are cleared: the next boot replays no remove and
        // compacts the dead slots away.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));
        UNIT_ASSERT_VALUES_EQUAL(3u, deleteRequestCount);
    }

    Y_UNIT_TEST(ShouldRejectRemoveHostWhileAnotherRemoveHostIsInFlight)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        ui32 deleteRequestCount = 0;
        bool dropNextAllocationResult = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                const auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() == 1 &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                            .DeleteDDisksSize() > 0)
                {
                    ++deleteRequestCount;
                }
            }
            if (dropNextAllocationResult &&
                type ==
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
                        EventType)
            {
                dropNextAllocationResult = false;
                return false;
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // The first remove sticks in flight (its result is dropped).
        dropNextAllocationResult = true;
        SendRemoveHostFromDBG(env, partition, 0, 2, 0);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, deleteRequestCount);

        // A second membership op is rejected while the first is in flight.
        SendRemoveHostFromDBG(env, partition, 0, 3, 0);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, deleteRequestCount);
    }

    // A committed remove marks the slot dead without touching live indices,
    // so further membership ops keep working in the same tablet run; the
    // dead slots are compacted away at the next start.
    Y_UNIT_TEST(ShouldAcceptAddHostAndRemoveHostAfterRemoveHostWithoutRestart)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        ui32 deleteRequestCount = 0;
        ui32 addRequestCount = 0;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                const auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() == 1) {
                    const auto& op =
                        msg->Record.GetDirectBlockGroupOperations(0);
                    if (op.HasDefineDirectBlockGroup()) {
                        ++addRequestCount;
                    }
                    if (op.DeleteDDisksSize() > 0) {
                        ++deleteRequestCount;
                    }
                }
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // Hosts are removed only after additions: grow the group to six hosts
        // [0,1,2,3,4,5] first. The add moves the group to generation 1.
        SendAddHostToDBG(env, partition, 0, 0);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, addRequestCount);

        // Remove host 2: slot 2 becomes a dead slot [0,1,+2,3,4,5].
        SendRemoveHostFromDBG(env, partition, 0, 2, 1);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, deleteRequestCount);

        // No freeze: an add right after the committed remove is accepted and
        // takes the fresh slot 6. The remove moved the group to generation 2.
        SendAddHostToDBG(env, partition, 0, 2);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(2u, addRequestCount);

        // Another remove in the same run is accepted too: live slot 3 of
        // [0,1,+2,3,4,5,6].
        SendRemoveHostFromDBG(env, partition, 0, 3, 3);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(2u, deleteRequestCount);

        // The restart compacts the dead slots away; no remove replays (both
        // commits cleared their intents).
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));
        UNIT_ASSERT_VALUES_EQUAL(2u, deleteRequestCount);
    }

    // A start compacts the dead slots even with a pending remove: the intent
    // names the host by DDiskId, so the replay finds it in the compacted list.
    Y_UNIT_TEST(ShouldReplayRemoveHostAfterCompaction)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        TVector<NKikimrBlobStorage::NDDisk::TDDiskId> deletes;
        bool dropNextDeleteRequest = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                const auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() == 1 &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                            .DeleteDDisksSize() > 0)
                {
                    deletes.push_back(
                        msg->Record.GetDirectBlockGroupOperations(0)
                            .GetDeleteDDisks(0)
                            .GetDDiskId());
                    if (dropNextDeleteRequest) {
                        dropNextDeleteRequest = false;
                        return false;
                    }
                }
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // Grow the group to seven hosts, then remove host 1: slot 1 is dead.
        SendAddHostToDBG(env, partition, 0, 0);
        env.Sim(TDuration::Seconds(10));
        SendAddHostToDBG(env, partition, 0, 1);
        env.Sim(TDuration::Seconds(10));
        SendRemoveHostFromDBG(env, partition, 0, 1, 2);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, deletes.size());

        // Start removing host 3, but BSC never sees the delete: the intent
        // stays persisted.
        dropNextDeleteRequest = true;
        SendRemoveHostFromDBG(env, partition, 0, 3, 3);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(2u, deletes.size());

        // The restart compacts the dead slot away, so the plan's host moves
        // from index 3 to 2. The replay deletes the very DDisk the plan named.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));
        UNIT_ASSERT_VALUES_EQUAL(3u, deletes.size());
        UNIT_ASSERT_VALUES_EQUAL(
            deletes[1].ShortDebugString(),
            deletes[2].ShortDebugString());

        // The plan is finished, so the next start replays nothing.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));
        UNIT_ASSERT_VALUES_EQUAL(3u, deletes.size());
    }

    // The same for a pending add: the new host takes the slot after the
    // compacted ones.
    Y_UNIT_TEST(ShouldReplayAddHostAfterCompaction)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        ui32 addRequestCount = 0;
        ui32 deleteRequestCount = 0;
        bool dropNextAllocationResult = false;
        // The replayed add lands at slot 5 of a six-host group; the copy to
        // it is finished once vchunk 0 reports the slot as a full ddisk.
        bool copyToSlot5Started = false;
        bool copyToSlot5Finished = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                const auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() == 1) {
                    const auto& op =
                        msg->Record.GetDirectBlockGroupOperations(0);
                    if (op.HasDefineDirectBlockGroup()) {
                        ++addRequestCount;
                    }
                    if (op.DeleteDDisksSize() > 0) {
                        ++deleteRequestCount;
                    }
                }
            }
            if (dropNextAllocationResult &&
                type ==
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
                        EventType)
            {
                dropNextAllocationResult = false;
                return false;
            }
            if (type ==
                TEvPartitionDirectPrivate::TEvUpdateDirtyMapState::EventType)
            {
                const auto* msg = ev->Get<
                    TEvPartitionDirectPrivate::TEvUpdateDirtyMapState>();
                if (msg->VChunkIndex == 0) {
                    if (msg->State.DDiskStatesSize() == 6 &&
                        msg->State.GetDDiskStates(5)
                                .GetBehind()
                                .GetEncodingCase() !=
                            TBlockFieldProto::ENCODING_NOT_SET)
                    {
                        copyToSlot5Started = true;
                    }
                    if (copyToSlot5Started && msg->State.DDiskStatesSize() == 0)
                    {
                        copyToSlot5Finished = true;
                    }
                }
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);
        PersistDDiskTouch(env, partition, 0);

        // Grow the group to six hosts, then remove host 2: slot 2 is dead and
        // the group is at generation 2.
        SendAddHostToDBG(env, partition, 0, 0);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, addRequestCount);
        SendRemoveHostFromDBG(env, partition, 0, 2, 1);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, deleteRequestCount);

        // Start an add whose result is dropped: BSController granted the disk,
        // the plan is persisted, the connection is not.
        dropNextAllocationResult = true;
        SendAddHostToDBG(env, partition, 0, 2);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(2u, addRequestCount);

        // The restart compacts the dead slot away; the replay finishes the
        // add at slot 5.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));
        UNIT_ASSERT_VALUES_EQUAL(3u, addRequestCount);
        // Let the copy to the new host finish before the node goes down: a
        // restart with a copy read in flight is not a real node restart.
        const auto copyDeadline = runtime->GetClock() + TDuration::Minutes(5);
        runtime->Sim(
            [&] {
                return !copyToSlot5Finished &&
                       runtime->GetClock() < copyDeadline;
            });
        UNIT_ASSERT(copyToSlot5Finished);

        // The plan is finished, so the next start replays nothing.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));
        UNIT_ASSERT_VALUES_EQUAL(3u, addRequestCount);
        UNIT_ASSERT_VALUES_EQUAL(1u, deleteRequestCount);
    }

    Y_UNIT_TEST(BasicWriteReadPBufferReplication)
    {
        BasicWriteRead(EWriteMode::IndirectWrite);
    }

    Y_UNIT_TEST(BasicWriteReadDirectPBufferFilling)
    {
        BasicWriteRead(EWriteMode::DirectWrite);
    }

    Y_UNIT_TEST(ShouldWriteAndReadBlocksInDifferentRegionsPBufferReplication)
    {
        ShouldWriteAndReadBlocksInDifferentRegions(EWriteMode::IndirectWrite);
    }

    Y_UNIT_TEST(ShouldWriteAndReadBlocksInDifferentRegionsDirectPBufferFilling)
    {
        ShouldWriteAndReadBlocksInDifferentRegions(EWriteMode::DirectWrite);
    }

    Y_UNIT_TEST(ShouldWriteAndRead8KDifferentRegionsDirectPBufferFilling)
    {
        ShouldWriteAndReadBlocksInDifferentRegions(
            EWriteMode::DirectWrite,
            8_KB);
    }

    Y_UNIT_TEST(ShouldWriteAndRead128KDifferentRegionsDirectPBufferFilling)
    {
        ShouldWriteAndReadBlocksInDifferentRegions(
            EWriteMode::DirectWrite,
            128_KB);
    }

    Y_UNIT_TEST(ShouldWriteAndRead8KDifferentRegionsPBufferReplication)
    {
        ShouldWriteAndReadBlocksInDifferentRegions(
            EWriteMode::IndirectWrite,
            8_KB);
    }

    Y_UNIT_TEST(ShouldWriteAndRead128KDifferentRegionsPBufferReplication)
    {
        ShouldWriteAndReadBlocksInDifferentRegions(
            EWriteMode::IndirectWrite,
            128_KB);
    }

    Y_UNIT_TEST(RandomWritesPBufferReplication)
    {
        RandomWrites(EWriteMode::IndirectWrite);
    }

    Y_UNIT_TEST(RandomWritesDirectPBufferFilling)
    {
        RandomWrites(EWriteMode::DirectWrite);
    }

    Y_UNIT_TEST(ShouldWriteAndReadMultipleBlocksPBufferReplication)
    {
        ShouldWriteAndReadMultipleBlocks(EWriteMode::IndirectWrite);
    }

    Y_UNIT_TEST(ShouldWriteAndReadMultipleBlocksDirectPBufferFilling)
    {
        ShouldWriteAndReadMultipleBlocks(EWriteMode::DirectWrite);
    }

    Y_UNIT_TEST(ShouldWriteAndRead8KDirectPBufferFilling)
    {
        ShouldWriteAndReadMultipleBlocks(EWriteMode::DirectWrite, 8_KB);
    }

    Y_UNIT_TEST(ShouldWriteAndRead128KDirectPBufferFilling)
    {
        ShouldWriteAndReadMultipleBlocks(EWriteMode::DirectWrite, 128_KB);
    }

    Y_UNIT_TEST(ShouldWriteAndRead8KPBufferReplication)
    {
        ShouldWriteAndReadMultipleBlocks(EWriteMode::IndirectWrite, 8_KB);
    }

    Y_UNIT_TEST(ShouldWriteAndRead128KPBufferReplication)
    {
        ShouldWriteAndReadMultipleBlocks(EWriteMode::IndirectWrite, 128_KB);
    }

    Y_UNIT_TEST(ShouldRejectUnsupportedBlockSize)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        WaitForTabletBoot(env);

        auto volumeConfig = CreateVolumeConfig(32768, 3);
        auto updateEvent =
            std::make_unique<NKikimr::TEvBlockStore::TEvUpdateVolumeConfig>();
        updateEvent->Record.MutableVolumeConfig()->CopyFrom(volumeConfig);
        updateEvent->Record.SetTxId(1);

        const TActorId& edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        env.Runtime->SendToPipe(
            PartitionTabletId,
            edge,
            updateEvent.release(),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());

        auto response = env.WaitForEdgeActorEvent<
            NKikimr::TEvBlockStore::TEvUpdateVolumeConfigResponse>(edge);
        UNIT_ASSERT(
            response->Get()->Record.GetStatus() == NKikimrBlockStore::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetTxId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            response->Get()->Record.GetOrigin(),
            PartitionTabletId);
    }

    Y_UNIT_TEST(ShouldReplyOkToRepeatedAppliedVolumeConfig)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        CreatePartitionTablet(env);

        const auto volumeConfig = CreateVolumeConfig(32768);
        const auto response = SendUpdateVolumeConfig(env, volumeConfig, 2);
        UNIT_ASSERT(response.GetStatus() == NKikimrBlockStore::OK);
        UNIT_ASSERT_VALUES_EQUAL(response.GetTxId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response.GetOrigin(), PartitionTabletId);
    }

    Y_UNIT_TEST(ShouldReplyOkToNewerVolumeConfig)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        CreatePartitionTablet(env);

        auto volumeConfig = CreateVolumeConfig(32768);
        volumeConfig.SetVersion(1);
        const auto response = SendUpdateVolumeConfig(env, volumeConfig, 2);
        UNIT_ASSERT(response.GetStatus() == NKikimrBlockStore::OK);
        UNIT_ASSERT_VALUES_EQUAL(response.GetTxId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response.GetOrigin(), PartitionTabletId);
    }

    // A second UpdateVolumeConfig before the first allocation reply is applied
    // sends a second InitialAllocation. Hold only the replies already
    // forwarded to the partition, so the proxy goes idle and the second send
    // also returns OK. Start() must still run once.
    Y_UNIT_TEST(ShouldStartOnceOnRepeatedInitialAllocation)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        ui32 allocationSends = 0;
        ui32 fastPathReadyCount = 0;
        bool holdPartitionResults = true;
        TVector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldResults;

        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            const ui32 type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                const auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.QueriesSize() > 0) {
                    ++allocationSends;
                }
            }

            // The proxy forwards the BSC result to the partition. Results
            // still addressed to the proxy must pass, or the proxy stays
            // busy and the second send is only a TRYLATER.
            if (holdPartitionResults &&
                type ==
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
                        EventType)
            {
                if (auto* actor = runtime->GetActor(ev->GetRecipientRewrite()))
                {
                    if (dynamic_cast<TPartitionActor*>(actor)) {
                        heldResults.emplace_back(nodeId, std::move(ev));
                        return false;
                    }
                }
            }

            if (type ==
                TEvPartitionDirectPrivate::TEvFastPathServiceReady::EventType)
            {
                ++fastPathReadyCount;
            }

            return true;
        };

        WaitForTabletBoot(env);

        const auto volumeConfig = CreateVolumeConfig(DefaultVolumeBlockCount);
        const auto first = SendUpdateVolumeConfig(env, volumeConfig, 1);
        UNIT_ASSERT(first.GetStatus() == NKikimrBlockStore::OK);
        if (heldResults.size() < 1) {
            env.Sim(TDuration::Seconds(10));
        }
        UNIT_ASSERT_VALUES_EQUAL(1u, heldResults.size());
        UNIT_ASSERT_VALUES_EQUAL(1u, allocationSends);

        const auto second = SendUpdateVolumeConfig(env, volumeConfig, 2);
        UNIT_ASSERT(second.GetStatus() == NKikimrBlockStore::OK);
        if (heldResults.size() < 2) {
            env.Sim(TDuration::Seconds(10));
        }
        UNIT_ASSERT_VALUES_EQUAL(2u, allocationSends);
        UNIT_ASSERT_VALUES_EQUAL(2u, heldResults.size());
        for (const auto& [nodeId, ev]: heldResults) {
            Y_UNUSED(nodeId);
            const auto* msg = ev->Get<
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult>();
            UNIT_ASSERT_VALUES_EQUAL(
                NKikimrProto::EReplyStatus::OK,
                msg->Record.GetStatus());
        }

        holdPartitionResults = false;
        for (auto& [nodeId, ev]: heldResults) {
            runtime->Schedule(TDuration::Zero(), ev.release(), nullptr, nodeId);
        }
        heldResults.clear();

        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1u, fastPathReadyCount);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        StopFastPathService(env, PartitionTabletId, edge);
    }

    // Test implementation for IndirectWrite write mode
    Y_UNIT_TEST(WriteToManyPBuffersFallback)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        // set big writeHedgingDelay for test pure fallback to direct writes
        auto scopedService = SetupStorage(
            env,
            EWriteMode::IndirectWrite,
            TDuration::Seconds(10));

        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);

        bool alreadyOnce{};
        size_t singleWriteRequestsCounter{};
        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                NDDisk::TEvWritePersistentBuffer::EventType)
            {
                ++singleWriteRequestsCounter;
                return true;
            }

            if (ev->GetTypeRewrite() ==
                NDDisk::TEvWritePersistentBuffersResult::EventType)
            {
                if (!alreadyOnce) {
                    alreadyOnce = true;

                    auto* msg =
                        ev->Get<NDDisk::TEvWritePersistentBuffersResult>();
                    auto& pb0Result = (*msg->Record.MutableResult())[0];
                    pb0Result.MutableResult()->SetStatus(
                        NKikimrBlobStorage::NDDisk::TReplyStatus_E_ERROR);
                    auto& pb1Result = (*msg->Record.MutableResult())[1];
                    pb1Result.MutableResult()->SetStatus(
                        NKikimrBlobStorage::NDDisk::TReplyStatus_E_ERROR);

                    runtime->Schedule(
                        TDuration::Seconds(3),
                        ev.release(),
                        nullptr,
                        nodeId);

                    return false;
                }
            }

            return true;
        };

        auto expectedData = TString(1024, 'A') + TString(1024, 'B') +
                            TString(1024, 'C') + TString(1024, 'D');
        {
            auto request =
                std::make_unique<TEvService::TEvWriteBlocksRequest>();
            request->Record.SetStartIndex(1);
            request->Record.MutableBlocks()->AddBuffers(expectedData);

            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());

            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);

            // 2 - the number of errors which we set in this test
            // 3 - the number of TEvWritePersistentBuffer requests in the
            // blobstorage's implementation of TEvWritePersistentBuffers.
            // This test will fail in case of the implementation's changing - we
            // will have to fix it.
            UNIT_ASSERT_VALUES_EQUAL(singleWriteRequestsCounter, 2 + 3);
        }

        // Read written block from persistent buffer
        {
            auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
            request->Record.SetStartIndex(1);
            request->Record.SetBlocksCount(1);

            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());

            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                res->Get()->Record.GetError().GetCode(),
                FormatError(res->Get()->Record.GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                res->Get()->Record.GetBlocks().BuffersSize());
            UNIT_ASSERT_VALUES_EQUAL(
                res->Get()->Record.GetBlocks().GetBuffers(0),
                expectedData);
        }

        StopFastPathService(env, partition, edge);
    }

    Y_UNIT_TEST(ShouldSelectWriteModeByDiskWideInflight)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        // Set maxInflightWritesForDirectWrite=1,
        // first write should be DirectWrite,
        // second one should be IndirectWrite.
        auto scopedService = SetupStorage(
            env,
            EWriteMode::IndirectWrite,
            TDuration::Seconds(10),
            /*pbufferCleanupLsnStep=*/0,
            /*syncRequestsBatchSize=*/0,
            /*maxInflightWritesForDirectWrite=*/1);

        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);

        size_t singularWriteCount = 0;
        size_t pluralWriteCount = 0;
        bool holdWrites = true;
        TVector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldWrites;

        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                NDDisk::TEvWritePersistentBuffer::EventType)
            {
                ++singularWriteCount;
                if (holdWrites) {
                    heldWrites.emplace_back(nodeId, std::move(ev));
                    return false;
                }
            }

            if (ev->GetTypeRewrite() ==
                NDDisk::TEvWritePersistentBuffers::EventType)
            {
                ++pluralWriteCount;
                if (holdWrites) {
                    heldWrites.emplace_back(nodeId, std::move(ev));
                    return false;
                }
            }

            return true;
        };

        auto sendWrite = [&](ui64 startIndex, char fill)
        {
            auto request =
                std::make_unique<TEvService::TEvWriteBlocksRequest>();
            request->Record.SetStartIndex(startIndex);
            request->Record.MutableBlocks()->AddBuffers(TString(4096, fill));
            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());
        };

        sendWrite(1, 'A');
        runtime->Sim([&] { return singularWriteCount < 3; });
        UNIT_ASSERT_VALUES_EQUAL(0u, pluralWriteCount);
        UNIT_ASSERT(singularWriteCount >= 3);

        sendWrite(100, 'B');
        runtime->Sim([&] { return pluralWriteCount == 0; });
        UNIT_ASSERT(pluralWriteCount > 0);

        holdWrites = false;
        for (auto& [nodeId, ev]: heldWrites) {
            runtime->Schedule(TDuration::Zero(), ev.release(), nullptr, nodeId);
        }
        heldWrites.clear();

        for (size_t i = 0; i < 2; ++i) {
            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                res->Get()->Record.GetError().GetCode(),
                FormatError(res->Get()->Record.GetError()));
        }

        auto readBlock = [&](ui64 startIndex, char fill)
        {
            auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
            request->Record.SetStartIndex(startIndex);
            request->Record.SetBlocksCount(1);
            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());

            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                res->Get()->Record.GetError().GetCode(),
                FormatError(res->Get()->Record.GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                res->Get()->Record.GetBlocks().BuffersSize());
            UNIT_ASSERT_VALUES_EQUAL(
                res->Get()->Record.GetBlocks().GetBuffers(0),
                TString(4096, fill));
        };

        readBlock(1, 'A');
        readBlock(100, 'B');

        const size_t pluralBeforeThird = pluralWriteCount;
        singularWriteCount = 0;
        sendWrite(200, 'C');
        runtime->Sim([&] { return singularWriteCount < 3; });
        UNIT_ASSERT_VALUES_EQUAL(pluralBeforeThird, pluralWriteCount);
        UNIT_ASSERT(singularWriteCount >= 3);

        {
            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                res->Get()->Record.GetError().GetCode(),
                FormatError(res->Get()->Record.GetError()));
        }

        StopFastPathService(env, partition, edge);
    }

    Y_UNIT_TEST(ShouldWriteAndReadFromHandoffPersistentBuffers)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);

        auto writeRequestsCount = 0;
        auto readRequestsCount = 0;
        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                NDDisk::TEvWritePersistentBuffer::EventType)
            {
                if (writeRequestsCount++ < 2) {
                    return false;
                }
            }

            if (ev->GetTypeRewrite() ==
                NDDisk::TEvReadPersistentBuffer::EventType)
            {
                if (readRequestsCount++ < 1) {
                    auto response =
                        std::make_unique<NDDisk::TEvReadPersistentBufferResult>(
                            NKikimrBlobStorage::NDDisk::
                                TReplyStatus_E_INCORRECT_REQUEST,
                            "Disk not found");

                    runtime->Send(
                        new IEventHandle(
                            ev->Sender,
                            ev->Recipient,
                            response.release(),
                            0,
                            ev->Cookie),
                        nodeId);

                    return false;
                }
            }

            return true;
        };

        auto expectedData = TString(1024, 'A') + TString(1024, 'B') +
                            TString(1024, 'C') + TString(1024, 'D');
        {
            auto request =
                std::make_unique<TEvService::TEvWriteBlocksRequest>();
            request->Record.SetStartIndex(1);
            request->Record.MutableBlocks()->AddBuffers(expectedData);

            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());

            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
        }

        // Read written block from persistent buffer
        {
            auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
            request->Record.SetStartIndex(1);
            request->Record.SetBlocksCount(1);

            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());

            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                res->Get()->Record.GetError().GetCode(),
                FormatError(res->Get()->Record.GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                res->Get()->Record.GetBlocks().BuffersSize());
            UNIT_ASSERT_VALUES_EQUAL(
                res->Get()->Record.GetBlocks().GetBuffers(0),
                expectedData);
        }

        StopFastPathService(env, partition, edge);
    }

    Y_UNIT_TEST(ShouldRestorePartitionAfterRestart)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::IndirectWrite);

        auto partition = CreatePartitionTablet(env);

        auto expectedData = TString(1024, 'A') + TString(1024, 'B') +
                            TString(1024, 'C') + TString(1024, 'D');

        {
            const TActorId& edge = runtime->AllocateEdgeActor(
                env.Settings.ControllerNodeId,
                __FILE__,
                __LINE__);

            auto loadActorAdapter =
                GetLoadActorAdapterActorId(env, partition, edge);

            auto request =
                std::make_unique<TEvService::TEvWriteBlocksRequest>();
            request->Record.SetStartIndex(1);
            request->Record.MutableBlocks()->AddBuffers(expectedData);

            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());

            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvWriteBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT(res->Get()->Record.MutableError()->GetCode() == S_OK);
        }

        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::IndirectWrite));

        {
            const TActorId& edge = runtime->AllocateEdgeActor(
                env.Settings.ControllerNodeId,
                __FILE__,
                __LINE__);

            auto loadActorAdapter =
                GetLoadActorAdapterActorId(env, partition, edge);

            auto request = std::make_unique<TEvService::TEvReadBlocksRequest>();
            request->Record.SetStartIndex(1);
            request->Record.SetBlocksCount(1);

            runtime->Send(
                new IEventHandle(loadActorAdapter, edge, request.release()),
                edge.NodeId());

            auto res =
                env.WaitForEdgeActorEvent<TEvService::TEvReadBlocksResponse>(
                    edge,
                    false);
            UNIT_ASSERT_VALUES_EQUAL_C(
                S_OK,
                res->Get()->Record.GetError().GetCode(),
                FormatError(res->Get()->Record.GetError()));
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                res->Get()->Record.GetBlocks().BuffersSize());
            UNIT_ASSERT_VALUES_EQUAL(
                res->Get()->Record.GetBlocks().GetBuffers(0),
                expectedData);
        }
    }

    // PBuffer cleanup: once the write LSN advances by PBufferCleanupLsnStep the
    // tablet barrier-erases PBuffer records up to the cleanup bound. Drive two
    // write batches and assert a real barrier-erase (TEvErasePersistentBuffer
    // with Lsn > 0) reaches the persistent buffer, with no data lost.
    Y_UNIT_TEST(ShouldBarrierErasePBufferOnCleanup)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(
            env,
            EWriteMode::DirectWrite,
            TDuration::Seconds(1),
            /*pbufferCleanupLsnStep=*/4,
            /*syncRequestsBatchSize=*/1);

        auto partition = CreatePartitionTablet(env);
        PersistDDiskTouch(env, partition, 0);
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(
                EWriteMode::DirectWrite,
                TDuration::Seconds(1),
                /*pbufferCleanupLsnStep=*/4,
                /*syncRequestsBatchSize=*/1));

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);

        TVector<ui64> barrierEraseLsns;
        runtime->FilterFunction =
            [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                NDDisk::TEvErasePersistentBuffer::EventType)
            {
                barrierEraseLsns.push_back(
                    ev->Get<NDDisk::TEvErasePersistentBuffer>()
                        ->Record.GetLsn());
            }
            return true;
        };

        constexpr ui64 BlockCount = 16;
        TVector<TString> data(BlockCount);
        for (ui64 i = 0; i < BlockCount; ++i) {
            data[i] = NUnitTest::RandomString(DefaultBlockSize, i);
        }

        // First batch: let it flush+erase so the cleanup floor moves past
        // lsn 1 (a barrier of lsn 0 is suppressed by design).
        for (ui64 i = 0; i < BlockCount / 2; ++i) {
            WriteBlock(env, loadActorAdapter, edge, i, data[i]);
        }
        env.Sim(TDuration::Seconds(10));

        // Second batch: still in flight when cleanup triggers, so the barrier
        // fires at (oldest-in-flight lsn - 1) > 0.
        for (ui64 i = BlockCount / 2; i < BlockCount; ++i) {
            WriteBlock(env, loadActorAdapter, edge, i, data[i]);
        }
        env.Sim(TDuration::Seconds(10));

        ui64 maxBarrierLsn = 0;
        for (const ui64 lsn: barrierEraseLsns) {
            if (lsn > maxBarrierLsn) {
                maxBarrierLsn = lsn;
            }
        }
        // A real barrier reached the PBuffer and never erased the newest write
        // (exact lsn is timing-dependent in this sustained-flow test).
        UNIT_ASSERT_C(
            maxBarrierLsn > 0 && maxBarrierLsn < BlockCount,
            "barrier lsn outside (0, " << BlockCount << "): " << maxBarrierLsn);

        // Nothing extra was erased: every block still reads back correctly.
        for (ui64 i = 0; i < BlockCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                ReadBlock(env, loadActorAdapter, edge, i),
                data[i]);
        }

        StopFastPathService(env, partition, edge);
    }

    // PBuffer cleanup must never barrier-erase a record that has not been
    // per-record erased yet (still in the dirty map) - even one already
    // flushed to DDisk; erasing it out from under the dirty map desyncs it
    // from the PBuffer. We let an initial batch flush+erase (advancing the
    // floor so the barrier fires), then hold back every per-record erase and
    // assert the barrier stops at the floor, never reaching the un-erased
    // records.
    Y_UNIT_TEST(ShouldNotBarrierEraseUnerasedRecords)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(
            env,
            EWriteMode::DirectWrite,
            TDuration::Seconds(1),
            /*pbufferCleanupLsnStep=*/2,
            /*syncRequestsBatchSize=*/1);

        auto partition = CreatePartitionTablet(env);
        PersistDDiskTouch(env, partition, 0);
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(
                EWriteMode::DirectWrite,
                TDuration::Seconds(1),
                /*pbufferCleanupLsnStep=*/2,
                /*syncRequestsBatchSize=*/1));

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);

        bool holdErases = false;
        TVector<ui64> barrierEraseLsns;
        runtime->FilterFunction =
            [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type == NDDisk::TEvErasePersistentBuffer::EventType) {
                barrierEraseLsns.push_back(
                    ev->Get<NDDisk::TEvErasePersistentBuffer>()
                        ->Record.GetLsn());
            } else if (
                holdErases &&
                type == NDDisk::TEvBatchErasePersistentBuffer::EventType)
            {
                return false;   // flush succeeds, but the record is never
                                // erased
            }
            return true;
        };

        // lsn == cumulative write count (one lsn per write on a fresh volume),
        // so the first ErasedCount writes get lsns 1..ErasedCount and the held
        // records get lsns > ErasedCount.
        constexpr ui64 ErasedCount = 4;
        constexpr ui64 UnerasedCount = 8;
        TVector<TString> data(ErasedCount + UnerasedCount);
        for (ui64 i = 0; i < data.size(); ++i) {
            data[i] = NUnitTest::RandomString(DefaultBlockSize, 1000 + i);
        }

        // Erased batch: flush + per-record erase, advancing the cleanup floor
        // past lsn 1 so the barrier can fire.
        for (ui64 i = 0; i < ErasedCount; ++i) {
            WriteBlock(env, loadActorAdapter, edge, i, data[i]);
        }
        env.Sim(TDuration::Seconds(10));

        // From now on records flush but are never erased -> they stay in the
        // dirty map, so the barrier must not advance past them.
        holdErases = true;
        for (ui64 i = ErasedCount; i < ErasedCount + UnerasedCount; ++i) {
            WriteBlock(env, loadActorAdapter, edge, i, data[i]);
        }
        env.Sim(TDuration::Seconds(5));

        ui64 maxBarrierLsn = 0;
        for (const ui64 lsn: barrierEraseLsns) {
            if (lsn > maxBarrierLsn) {
                maxBarrierLsn = lsn;
            }
        }
        // Floor pinned at ErasedCount+1, so the barrier lands exactly at
        // ErasedCount and never reaches the un-erased records.
        UNIT_ASSERT_VALUES_EQUAL(maxBarrierLsn, ErasedCount);

        // The un-erased records still read back correctly.
        for (ui64 i = ErasedCount; i < ErasedCount + UnerasedCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                ReadBlock(env, loadActorAdapter, edge, i),
                data[i]);
        }

        StopFastPathService(env, partition, edge);
    }

    // The tablet-wide cleanup barrier is broadcast per DBG, and many DBGs of
    // the tablet share the same pbuffer endpoints (each node/pdisk/slot keeps
    // one barrier per tabletId). Without dedup a single cleanup tick sends the
    // same barrier lsn to a shared endpoint once per DBG on it - a
    // non-advancing MoveBarrier that DDisk logs as an error. Assert each
    // pbuffer receives any given barrier lsn at most once.
    Y_UNIT_TEST(ShouldNotResendSameBarrierToPBuffer)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(
            env,
            EWriteMode::DirectWrite,
            TDuration::Seconds(1),
            /*pbufferCleanupLsnStep=*/4,
            /*syncRequestsBatchSize=*/1);

        auto partition = CreatePartitionTablet(env);
        PersistDDiskTouch(env, partition, 0);
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(
                EWriteMode::DirectWrite,
                TDuration::Seconds(1),
                /*pbufferCleanupLsnStep=*/4,
                /*syncRequestsBatchSize=*/1));

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);

        // Barrier lsn of every TEvErasePersistentBuffer, grouped by the pbuffer
        // it was sent to.
        TMap<TActorId, TVector<ui64>> barrierLsnsByRecipient;
        runtime->FilterFunction =
            [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                NDDisk::TEvErasePersistentBuffer::EventType)
            {
                barrierLsnsByRecipient[ev->GetRecipientRewrite()].push_back(
                    ev->Get<NDDisk::TEvErasePersistentBuffer>()
                        ->Record.GetLsn());
            }
            return true;
        };

        constexpr ui64 BlockCount = 16;
        TVector<TString> data(BlockCount);
        for (ui64 i = 0; i < BlockCount; ++i) {
            data[i] = NUnitTest::RandomString(DefaultBlockSize, i);
        }

        // Two batches so the cleanup floor moves past lsn 1 and a non-zero
        // barrier fires while later writes are still in flight - each cleanup
        // tick fans the same bound out to the shared pbuffer endpoints.
        for (ui64 i = 0; i < BlockCount / 2; ++i) {
            WriteBlock(env, loadActorAdapter, edge, i, data[i]);
        }
        env.Sim(TDuration::Seconds(10));
        for (ui64 i = BlockCount / 2; i < BlockCount; ++i) {
            WriteBlock(env, loadActorAdapter, edge, i, data[i]);
        }
        env.Sim(TDuration::Seconds(10));

        // A non-zero barrier actually reached a pbuffer (so the check is not
        // vacuous), and no pbuffer received the same barrier lsn twice.
        ui64 maxBarrierLsn = 0;
        for (const auto& [recipient, lsns]: barrierLsnsByRecipient) {
            THashSet<ui64> seen;
            for (const ui64 lsn: lsns) {
                UNIT_ASSERT_C(
                    seen.insert(lsn).second,
                    "pbuffer " << recipient << " got barrier lsn " << lsn
                               << " more than once");
                maxBarrierLsn = Max(maxBarrierLsn, lsn);
            }
        }
        UNIT_ASSERT_C(
            maxBarrierLsn > 0,
            "no non-zero barrier reached a pbuffer");

        // No data lost.
        for (ui64 i = 0; i < BlockCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(
                ReadBlock(env, loadActorAdapter, edge, i),
                data[i]);
        }

        StopFastPathService(env, partition, edge);
    }

    Y_UNIT_TEST(MonitoringPageRenders)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 tabletId = CreatePartitionTablet(env);

        PersistDDiskTouch(env, tabletId, 0);
        PersistDDiskTouch(env, tabletId, 1);
        PersistDDiskTouch(env, tabletId, 2);

        auto firstUpdate = SendVChunkConfigUpdate(env, tabletId, 1, 2);
        auto secondConfig =
            TVChunkConfig::MakeDefault(2, DirectBlockGroupHostCount, 4);
        for (THostIndex host = 0; host < secondConfig.GetHostCount(); ++host) {
            if (secondConfig.GetDDiskRole(host) == EHostRole::Primary) {
                secondConfig.DisableHost(host);
                break;
            }
        }
        auto secondUpdate =
            SendVChunkConfigUpdate(env, tabletId, std::move(secondConfig));
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(
            EPersistResult::Success,
            firstUpdate.GetValue(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(
            EPersistResult::Success,
            secondUpdate.GetValue(TDuration::Seconds(10)));

        const auto renderOverview = [&]
        {
            const TActorId edge = runtime->AllocateEdgeActor(
                env.Settings.ControllerNodeId,
                __FILE__,
                __LINE__);
            runtime->SendToPipe(
                tabletId,
                edge,
                new NActors::NMon::TEvRemoteHttpInfo(
                    "/app?TabletID=" + ToString(tabletId)),
                0,
                TTestActorSystem::GetPipeConfigWithRetries());

            auto response =
                env.WaitForEdgeActorEvent<NActors::NMon::TEvRemoteHttpInfoRes>(
                    edge);
            UNIT_ASSERT(response);
            return response->Get()->Html;
        };

        TString html = renderOverview();
        UNIT_ASSERT(!html.empty());
        UNIT_ASSERT_STRING_CONTAINS(html, "<h3>Overview</h3>");
        UNIT_ASSERT_STRING_CONTAINS(
            html,
            TStringBuilder() << "<td>TabletId</td><td>" << tabletId);
        UNIT_ASSERT_STRING_CONTAINS(html, "Disk size");
        UNIT_ASSERT_STRING_CONTAINS(html, "VChunk size");
        UNIT_ASSERT_STRING_CONTAINS(html, "Region size");
        UNIT_ASSERT_STRING_CONTAINS(html, "Regions");
        UNIT_ASSERT_STRING_CONTAINS(html, "Touched VChunks</td><td>3 /");
        UNIT_ASSERT_STRING_CONTAINS(
            html,
            "1.13 GiB = 128.00 MiB * 8 (Enabled DDisk) + "
            "128.00 MiB * 1 (Disabled DDisk)");

        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));

        html = renderOverview();
        UNIT_ASSERT_STRING_CONTAINS(
            html,
            "1.13 GiB = 128.00 MiB * 8 (Enabled DDisk) + "
            "128.00 MiB * 1 (Disabled DDisk)");
    }

    Y_UNIT_TEST(ChaosMonitoringPageUpdatesNodeState)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 tabletId = CreatePartitionTablet(env);
        const TActorId edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        const auto query = [&](TString request, HTTP_METHOD method)
        {
            runtime->SendToPipe(
                tabletId,
                edge,
                new NActors::NMon::TEvRemoteHttpInfo(request, method),
                0,
                TTestActorSystem::GetPipeConfigWithRetries());

            auto response =
                env.WaitForEdgeActorEvent<NActors::NMon::TEvRemoteHttpInfoRes>(
                    edge,
                    false);
            UNIT_ASSERT(response);
            return response->Get()->Html;
        };

        constexpr ui32 NodeId = 100500;
        const TString requestPrefix =
            "/app?TabletID=" + ToString(tabletId) + "&page=chaos";

        const TString initial = query(requestPrefix, HTTP_METHOD_GET);
        UNIT_ASSERT_STRING_CONTAINS(initial, "DBG #0");

        const TString disable = query(
            requestPrefix + "&action=disable&node=" + ToString(NodeId) +
                "&dbg=0",
            HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(disable, "configuration updated");

        const TString disabled = query(requestPrefix, HTTP_METHOD_GET);
        UNIT_ASSERT_STRING_CONTAINS(disabled, "Node 100500");
        UNIT_ASSERT_STRING_CONTAINS(
            disabled,
            "action=enable&node=100500&dbg=0");

        const TString disableAll = query(
            requestPrefix + "&action=disable&node=" + ToString(NodeId) +
                "&dbg=all",
            HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(disableAll, "configuration updated");

        const TString allDisabled = query(requestPrefix, HTTP_METHOD_GET);
        UNIT_ASSERT_STRING_CONTAINS(
            allDisabled,
            "action=enable&node=100500&dbg=all");

        const TString enable = query(
            requestPrefix + "&action=enable&node=" + ToString(NodeId) +
                "&dbg=all",
            HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(enable, "configuration updated");

        const TString enabled = query(requestPrefix, HTTP_METHOD_GET);
        UNIT_ASSERT_STRING_CONTAINS(
            enabled,
            "action=disable&node=100500&dbg=0");
    }

    Y_UNIT_TEST(BalanceMonitoringPageRequestsManualBalancing)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 tabletId = CreatePartitionTablet(env);
        const TActorId edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        const auto query = [&](TStringBuf page, TStringBuf range)
        {
            runtime->SendToPipe(
                tabletId,
                edge,
                new NActors::NMon::TEvRemoteHttpInfo(
                    "/app?TabletID=" + ToString(tabletId) + "&page=" + page +
                        "&action=balance&" + range,
                    HTTP_METHOD_POST),
                0,
                TTestActorSystem::GetPipeConfigWithRetries());

            auto response =
                env.WaitForEdgeActorEvent<NActors::NMon::TEvRemoteHttpInfoRes>(
                    edge,
                    false);
            UNIT_ASSERT(response);
            return response->Get()->Html;
        };

        UNIT_ASSERT_STRING_CONTAINS(
            query("overview", "from=0&to=1"),
            "DDisk balancing requested.");
        UNIT_ASSERT_STRING_CONTAINS(
            query("overview", "from=0&to=32"),
            "DDisk balancing requested.");
        UNIT_ASSERT_STRING_CONTAINS(
            query("overview", "from=0&to=1&strategy=configured"),
            "&page=overview&strategy=configured");
        UNIT_ASSERT_STRING_CONTAINS(
            query("overview", "from=0&to=9999"),
            "Invalid DDisk balancing request.");
        UNIT_ASSERT_STRING_CONTAINS(
            query("overview", "from=invalid&to=1"),
            "Invalid DDisk balancing request.");
        UNIT_ASSERT_STRING_CONTAINS(
            query("overview", "from=1&to=1"),
            "Invalid DDisk balancing request.");
        UNIT_ASSERT_STRING_CONTAINS(
            query("dbg&dbg=1", "from=1&to=2&strategy=configured"),
            "&page=dbg&dbg=1&strategy=configured");
        UNIT_ASSERT_STRING_CONTAINS(
            query("dbg&dbg=1", "from=0&to=2"),
            "Invalid DDisk balancing request.");
    }

    Y_UNIT_TEST(DbgMonitoringPageRequestsHostRemoval)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 tabletId = CreatePartitionTablet(env);
        const TActorId edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        const auto query = [&](TStringBuf params, HTTP_METHOD method)
        {
            runtime->SendToPipe(
                tabletId,
                edge,
                new NActors::NMon::TEvRemoteHttpInfo(
                    "/app?TabletID=" + ToString(tabletId) + "&page=dbg&" +
                        params,
                    method),
                0,
                TTestActorSystem::GetPipeConfigWithRetries());

            auto response =
                env.WaitForEdgeActorEvent<NActors::NMon::TEvRemoteHttpInfoRes>(
                    edge,
                    false);
            UNIT_ASSERT(response);
            return response->Get()->Html;
        };

        // The DBG rejects the removal itself: the group has no extra host.
        const TString requested =
            query("dbg=1&action=removehost&host=0", HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(requested, "Remove host requested.");
        UNIT_ASSERT_STRING_CONTAINS(requested, "&page=dbg&dbg=1'");

        UNIT_ASSERT_STRING_CONTAINS(
            query("dbg=1&action=removehost&host=invalid", HTTP_METHOD_POST),
            "Invalid remove host request.");
        UNIT_ASSERT_STRING_CONTAINS(
            query("dbg=1&action=removehost&host=255", HTTP_METHOD_POST),
            "Invalid remove host request.");
        UNIT_ASSERT_STRING_CONTAINS(
            query("dbg=1&action=removehost", HTTP_METHOD_POST),
            "Invalid remove host request.");

        // GET renders the page and requests nothing.
        const TString page =
            query("dbg=1&action=removehost&host=0", HTTP_METHOD_GET);
        UNIT_ASSERT(!page.Contains("Remove host requested."));
        // Every host has a disabled remove button with the reason.
        UNIT_ASSERT_STRING_CONTAINS(
            page,
            "<span title='removal would shrink the group below");
        UNIT_ASSERT(!page.Contains("action=removehost"));
    }

    Y_UNIT_TEST(StandardTabletPageRenders)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 tabletId = CreatePartitionTablet(env);

        const TActorId edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        // Empty path (not "/app") renders the standard flat-tablet page.
        runtime->SendToPipe(
            tabletId,
            edge,
            new NActors::NMon::TEvRemoteHttpInfo(
                "?TabletID=" + ToString(tabletId)),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());

        auto response =
            env.WaitForEdgeActorEvent<NActors::NMon::TEvRemoteHttpInfoRes>(
                edge);
        UNIT_ASSERT(response);

        const TString& html = response->Get()->Html;
        // The standard tablet page: the info block, the Restart action, and the
        // "App" link to this tablet's own monitoring page.
        UNIT_ASSERT_STRING_CONTAINS(html, "Tablet generation");
        UNIT_ASSERT_STRING_CONTAINS(
            html,
            "RestartTabletID=" + ToString(tabletId));
        UNIT_ASSERT_STRING_CONTAINS(html, "tablets/app?");
    }

    Y_UNIT_TEST(ShouldSuicideOnPoisonByBlockedGeneration)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        TActorId bootstrapperId;
        const ui64 tabletId = CreatePartitionTablet(
            env,
            32768,
            DefaultBlockSize,
            &bootstrapperId);

        const TActorId edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        // Observe the tablet death via TEvTabletDead.
        bool bootstrapperDeathObserved = false;
        bool partitionDeathDelivered = false;
        const auto isExpectedTabletDeath = [&](IEventHandle& ev)
        {
            if (ev.GetTypeRewrite() != TEvTablet::TEvTabletDead::EventType) {
                return false;
            }

            const auto* msg = ev.Get<TEvTablet::TEvTabletDead>();
            if (msg->TabletID != tabletId) {
                return false;
            }

            UNIT_ASSERT_VALUES_EQUAL(
                TEvTablet::TEvTabletDead::ReasonPill,
                msg->Reason);
            return true;
        };
        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            Y_UNUSED(nodeId);
            if (isExpectedTabletDeath(*ev) &&
                ev->GetRecipientRewrite() == bootstrapperId)
            {
                bootstrapperDeathObserved = true;
                // Do not let the bootstrapper start a new tablet incarnation:
                // this test only verifies that the current one dies.
                return false;
            }
            if (ev->GetRecipientRewrite() == edge) {
                return false;
            }
            return true;
        };

        runtime->SendToPipe(
            tabletId,
            edge,
            std::make_unique<TEvPartitionDirectPrivate::TEvPoison>("test")
                .release(),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());

        runtime->Sim(
            [&]
            { return !bootstrapperDeathObserved || !partitionDeathDelivered; },
            [&](IEventHandle& ev)
            {
                if (isExpectedTabletDeath(ev) &&
                    ev.GetRecipientRewrite() != bootstrapperId)
                {
                    partitionDeathDelivered = true;
                }
            });

        UNIT_ASSERT(bootstrapperDeathObserved);
        UNIT_ASSERT(partitionDeathDelivered);
    }

    Y_UNIT_TEST(ShouldRestartOnTabletPipePoison)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        TActorId bootstrapperId;
        const ui64 tabletId = CreatePartitionTablet(
            env,
            32768,
            DefaultBlockSize,
            &bootstrapperId);

        const TActorId edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        bool bootstrapperDeathObserved = false;
        bool rebootObserved = false;
        const auto isExpectedTabletDeath = [&](IEventHandle& ev)
        {
            if (ev.GetTypeRewrite() != TEvTablet::TEvTabletDead::EventType) {
                return false;
            }

            const auto* msg = ev.Get<TEvTablet::TEvTabletDead>();
            if (msg->TabletID != tabletId) {
                return false;
            }

            UNIT_ASSERT_VALUES_EQUAL(
                TEvTablet::TEvTabletDead::ReasonPill,
                msg->Reason);
            return true;
        };
        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            Y_UNUSED(nodeId);
            if (isExpectedTabletDeath(*ev) &&
                ev->GetRecipientRewrite() == bootstrapperId)
            {
                bootstrapperDeathObserved = true;
            }
            if (ev->GetRecipientRewrite() == edge) {
                return false;
            }
            return true;
        };

        // Same event RestartTablet sends over the tablet pipe.
        runtime->SendToPipe(
            tabletId,
            edge,
            new TEvents::TEvPoison(),
            0,
            TTestActorSystem::GetPipeConfigWithRetries());

        runtime->Sim(
            [&] { return !bootstrapperDeathObserved || !rebootObserved; },
            [&](IEventHandle& ev)
            {
                if (ev.GetTypeRewrite() == TEvTablet::EvBoot &&
                    bootstrapperDeathObserved)
                {
                    rebootObserved = true;
                }
            });

        UNIT_ASSERT(bootstrapperDeathObserved);
        UNIT_ASSERT(rebootObserved);
    }

    Y_UNIT_TEST(ShouldKeepOtherDBGConnectionsWhenAddingHosts)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        // Record every add-host allocation round-trip. The request's NumDDisks
        // is the partition's belief about the group's size (current + 1); the
        // result's DDiskId count is BSController's post-op group size. An add
        // to one DBG must not affect either side's view of any other DBG.
        struct TAddHostRoundTrip
        {
            ui64 DbgId = 0;
            ui32 RequestedNumDDisks = 0;
            ui32 ResultNumDDisks = 0;
        };

        TVector<TAddHostRoundTrip> roundTrips;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            const auto type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() == 1) {
                    const auto& op =
                        msg->Record.GetDirectBlockGroupOperations(0);
                    roundTrips.push_back({
                        .DbgId = op.GetDirectBlockGroupId(),
                        .RequestedNumDDisks =
                            op.GetDefineDirectBlockGroup().GetNumDDisks(),
                    });
                }
            }
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
                    EventType)
            {
                auto* msg =
                    ev->Get<TEvBlobStorage::
                                TEvControllerAllocateDDiskBlockGroupResult>();
                if (msg->Record.DirectBlockGroupsSize() == 1 &&
                    !roundTrips.empty())
                {
                    roundTrips.back().ResultNumDDisks = static_cast<ui32>(
                        msg->Record.GetDirectBlockGroups(0).DDiskIdSize());
                }
            }
            return true;
        };

        const ui64 partition = CreatePartitionTablet(env);

        // See ShouldRequestDDiskAllocationForAddedHost for the throwaway
        // sender.
        auto addHost = [&](size_t dbgId, ui32 dbgConnectionsConfigGeneration)
        {
            const TActorId sender = runtime->AllocateEdgeActor(
                env.Settings.ControllerNodeId,
                __FILE__,
                __LINE__);
            env.Runtime->SendToPipe(
                partition,
                sender,
                new TEvPartitionDirectPrivate::TEvAddHostToDBG(
                    dbgId,
                    dbgConnectionsConfigGeneration),
                0,
                TTestActorSystem::GetPipeConfigWithRetries());
            runtime->DestroyActor(sender);
            env.Sim(TDuration::Seconds(10));
        };

        const auto defaultCount = static_cast<ui32>(DirectBlockGroupHostCount);

        // Grow DBG 0, then DBG 1: each add sees its own group at DBG
        // connections config generation 0 and grows only it.
        addHost(0, 0);
        addHost(1, 0);

        UNIT_ASSERT_VALUES_EQUAL(2u, roundTrips.size());
        UNIT_ASSERT_VALUES_EQUAL(0u, roundTrips[0].DbgId);
        UNIT_ASSERT_VALUES_EQUAL(
            defaultCount + 1,
            roundTrips[0].RequestedNumDDisks);
        UNIT_ASSERT_VALUES_EQUAL(
            defaultCount + 1,
            roundTrips[0].ResultNumDDisks);
        UNIT_ASSERT_VALUES_EQUAL(1u, roundTrips[1].DbgId);
        UNIT_ASSERT_VALUES_EQUAL(
            defaultCount + 1,
            roundTrips[1].RequestedNumDDisks);
        UNIT_ASSERT_VALUES_EQUAL(
            defaultCount + 1,
            roundTrips[1].ResultNumDDisks);

        // A third add probes DBG 0 after DBG 1's add: the partition must still
        // carry DBG 0's grown connections (request 7), and BSController must
        // still hold its 6-disk group (result 7). DBG 0 is at DBG
        // connections config generation 1 after its own add; DBG 1's add did
        // not touch it.
        addHost(0, 1);

        UNIT_ASSERT_VALUES_EQUAL(3u, roundTrips.size());
        UNIT_ASSERT_VALUES_EQUAL(0u, roundTrips[2].DbgId);
        UNIT_ASSERT_VALUES_EQUAL(
            defaultCount + 2,
            roundTrips[2].RequestedNumDDisks);
        UNIT_ASSERT_VALUES_EQUAL(
            defaultCount + 2,
            roundTrips[2].ResultNumDDisks);

        // Restart and probe DBG 0 again: the persisted connections must carry
        // all three adds. Only the request is asserted - it is sent before
        // (and regardless of) BSController's capacity for one more disk.
        RestartTabletNode(
            env,
            scopedService,
            CreateNbsConfig(EWriteMode::DirectWrite));

        addHost(0, 2);

        UNIT_ASSERT_VALUES_EQUAL(4u, roundTrips.size());
        UNIT_ASSERT_VALUES_EQUAL(0u, roundTrips[3].DbgId);
        UNIT_ASSERT_VALUES_EQUAL(
            defaultCount + 3,
            roundTrips[3].RequestedNumDDisks);
    }

    Y_UNIT_TEST(ShouldDeletePartition)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        TVector<NKikimrBlobStorage::NDDisk::TDDiskId> allocatedDDisks;
        TVector<NKikimrBlobStorage::NDDisk::TDDiskId> allocatedPBuffers;
        ui32 deallocateRequestCount = 0;

        // Wipe traffic: Max-lsn barrier erase hits every PBuffer;
        // DeleteTabletChunks hits every DDisk. Match request↔result by
        // (sender, cookie): request.Sender / result.Recipient are the
        // cleanup actor. Do not use the DDisk service id — RegisterService
        // aliases it to a different actor SelfId that appears as result.Sender.
        using TTransportCookie = std::pair<TActorId, ui64>;
        THashSet<TTransportCookie> pendingWipeBarriers;
        THashSet<TTransportCookie> wipeBarrierOks;
        THashSet<TTransportCookie> pendingDeleteChunks;
        THashSet<TTransportCookie> deleteChunksOks;
        bool captureWipeTraffic = false;
        bool deallocateBeforeWipeDone = false;
        bool deleteChunksBeforeWipeDone = false;
        ui32 deallocateOpSize = 0;
        bool deallocateOpMalformed = false;

        runtime->FilterFunction =
            [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev)
        {
            const ui32 type = ev->GetTypeRewrite();
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
                    EventType)
            {
                auto* msg =
                    ev->Get<TEvBlobStorage::
                                TEvControllerAllocateDDiskBlockGroupResult>();
                if (msg->Record.GetStatus() == NKikimrProto::OK &&
                    allocatedDDisks.empty())
                {
                    for (const auto& response: msg->Record.GetResponses()) {
                        for (const auto& node: response.GetNodes()) {
                            if (node.HasDDiskId()) {
                                allocatedDDisks.push_back(node.GetDDiskId());
                            }
                            if (node.HasPersistentBufferDDiskId()) {
                                allocatedPBuffers.push_back(
                                    node.GetPersistentBufferDDiskId());
                            }
                        }
                    }
                }
            }
            if (type ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() > 0 &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                        .HasDefineDirectBlockGroup() &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                            .GetDefineDirectBlockGroup()
                            .GetNumDDisks() == 0)
                {
                    if (!pendingDeleteChunks.empty()) {
                        deallocateBeforeWipeDone = true;
                    }
                    ++deallocateRequestCount;
                    deallocateOpSize =
                        msg->Record.DirectBlockGroupOperationsSize();
                    for (const auto& op:
                         msg->Record.GetDirectBlockGroupOperations())
                    {
                        if (!op.HasDefineDirectBlockGroup()) {
                            deallocateOpMalformed = true;
                            continue;
                        }
                        const auto& def = op.GetDefineDirectBlockGroup();
                        if (def.GetNumDDisks() != 0 ||
                            def.GetNumChunksPerDDisk() != 0 ||
                            def.GetNumPersistentBuffers() != 0)
                        {
                            deallocateOpMalformed = true;
                        }
                    }
                }
            }
            if (captureWipeTraffic) {
                if (type == NDDisk::TEvUnregisterPersistentBuffer::EventType) {
                    pendingWipeBarriers.insert({ev->Sender, ev->Cookie});
                }
                if (type ==
                    NDDisk::TEvUnregisterPersistentBufferResult::EventType)
                {
                    const TTransportCookie key{
                        ev->GetRecipientRewrite(),
                        ev->Cookie};
                    if (pendingWipeBarriers.contains(key)) {
                        const auto& record =
                            ev->Get<
                                  NDDisk::TEvUnregisterPersistentBufferResult>()
                                ->Record;
                        if (record.GetStatus() ==
                            NKikimrBlobStorage::NDDisk::TReplyStatus::OK)
                        {
                            wipeBarrierOks.insert(key);
                        }
                        pendingWipeBarriers.erase(key);
                    }
                }
                if (type == NDDisk::TEvDeleteTabletChunks::EventType) {
                    if (!pendingWipeBarriers.empty()) {
                        deleteChunksBeforeWipeDone = true;
                    }
                    pendingDeleteChunks.insert({ev->Sender, ev->Cookie});
                }
                if (type == NDDisk::TEvDeleteTabletChunksResult::EventType) {
                    const TTransportCookie key{
                        ev->GetRecipientRewrite(),
                        ev->Cookie};
                    if (pendingDeleteChunks.contains(key)) {
                        const auto& record =
                            ev->Get<NDDisk::TEvDeleteTabletChunksResult>()
                                ->Record;
                        if (record.GetStatus() ==
                            NKikimrBlobStorage::NDDisk::TReplyStatus::OK)
                        {
                            deleteChunksOks.insert(key);
                        }
                        pendingDeleteChunks.erase(key);
                    }
                }
            }
            return true;
        };

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        auto loadActorAdapter =
            GetLoadActorAdapterActorId(env, partition, edge);
        const TString data = NUnitTest::RandomString(DefaultBlockSize, 42);
        WriteBlock(env, loadActorAdapter, edge, 0, data);

        UNIT_ASSERT(!allocatedDDisks.empty());
        UNIT_ASSERT(!allocatedPBuffers.empty());

        captureWipeTraffic = true;
        const auto error = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(0u, error.GetCode(), FormatError(error));
        UNIT_ASSERT_VALUES_EQUAL(1u, deallocateRequestCount);
        UNIT_ASSERT(!deallocateBeforeWipeDone);
        UNIT_ASSERT(!deleteChunksBeforeWipeDone);
        UNIT_ASSERT_VALUES_EQUAL(VChunkPerRegionCount, deallocateOpSize);
        UNIT_ASSERT(!deallocateOpMalformed);

        UNIT_ASSERT(!TryGetLoadActorAdapterActorId(env, partition, edge));
        WriteBlockExpectFailure(
            env,
            loadActorAdapter,
            edge,
            0,
            NUnitTest::RandomString(DefaultBlockSize, 7));

        // Each allocated PB registration is retired before deallocating the
        // DBG.
        UNIT_ASSERT_VALUES_EQUAL_C(
            allocatedPBuffers.size(),
            wipeBarrierOks.size(),
            "unregister OK replies vs allocated PB registrations");
        UNIT_ASSERT_C(
            pendingWipeBarriers.empty(),
            "unanswered wipe barrier-erase keys: "
                << pendingWipeBarriers.size());

        // Every unique allocated DDisk got DeleteTabletChunks and replied OK.
        UNIT_ASSERT_VALUES_EQUAL_C(
            UniqueDDiskCount(allocatedDDisks),
            deleteChunksOks.size(),
            "DeleteTabletChunks OK replies vs unique allocated DDisks");
        UNIT_ASSERT_C(
            pendingDeleteChunks.empty(),
            "unanswered DeleteTabletChunks keys: "
                << pendingDeleteChunks.size());

        // BSController must have released every previously allocated entity:
        // re-deleting any of them returns NOT_FOUND.
        {
            const auto& ddisk = allocatedDDisks.front();
            auto rr = SendBscDirectBlockGroupOperation(
                env,
                partition,
                /*directBlockGroupId=*/0,
                [&](auto* op)
                { op->AddDeleteDDisks()->MutableDDiskId()->CopyFrom(ddisk); });
            UNIT_ASSERT_VALUES_EQUAL_C(
                NKikimrProto::NOT_FOUND,
                rr.GetStatus(),
                rr.GetErrorReason());
        }
        {
            const auto& pbuffer = allocatedPBuffers.front();
            auto rr = SendBscDirectBlockGroupOperation(
                env,
                partition,
                /*directBlockGroupId=*/0,
                [&](auto* op)
                {
                    op->AddDeletePersistentBuffers()
                        ->MutablePersistentBufferId()
                        ->CopyFrom(pbuffer);
                });
            UNIT_ASSERT_VALUES_EQUAL_C(
                NKikimrProto::NOT_FOUND,
                rr.GetStatus(),
                rr.GetErrorReason());
        }
    }

    Y_UNIT_TEST(ShouldDeletePartitionIdempotently)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);

        {
            const auto error = DeletePartition(env, partition, edge);
            UNIT_ASSERT_VALUES_EQUAL_C(0u, error.GetCode(), FormatError(error));
        }
        {
            // Second delete after teardown finished is a no-op.
            const auto error = DeletePartition(env, partition, edge);
            UNIT_ASSERT_VALUES_EQUAL_C(0u, error.GetCode(), FormatError(error));
        }

        UNIT_ASSERT(!TryGetLoadActorAdapterActorId(env, partition, edge));
    }

    Y_UNIT_TEST(ShouldFailDeleteWhenBscPipeBreaksDuringDeallocate)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);

        TActorId lastBscPipeClient;
        TActorId lastBscPipeOwner;
        bool injectPipeBreak = true;

        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            const ui32 type = ev->GetTypeRewrite();
            if (type == TEvTabletPipe::TEvClientConnected::EventType) {
                const auto* msg = ev->Get<TEvTabletPipe::TEvClientConnected>();
                if (msg->TabletId == MakeBSControllerID()) {
                    lastBscPipeClient = msg->ClientId;
                    lastBscPipeOwner = ev->GetRecipientRewrite();
                }
            }
            if (injectPipeBreak &&
                type == TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::
                            EventType)
            {
                auto* msg = ev->Get<
                    TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>();
                if (msg->Record.DirectBlockGroupOperationsSize() > 0 &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                        .HasDefineDirectBlockGroup() &&
                    msg->Record.GetDirectBlockGroupOperations(0)
                            .GetDefineDirectBlockGroup()
                            .GetNumDDisks() == 0 &&
                    lastBscPipeClient && lastBscPipeOwner)
                {
                    injectPipeBreak = false;
                    // Drop the deallocate and fail the in-flight delete via
                    // the cleanup actor that owns the BSC pipe.
                    runtime->Schedule(
                        TDuration::MilliSeconds(1),
                        IEventHandle::Create(
                            lastBscPipeOwner,
                            lastBscPipeClient,
                            NActors::NewEvent<
                                TEvTabletPipe::TEvClientDestroyed>(
                                MakeBSControllerID(),
                                lastBscPipeClient,
                                TActorId())),
                        nullptr,
                        nodeId);
                    return false;
                }
            }
            return true;
        };

        auto partition = CreatePartitionTablet(env);
        UNIT_ASSERT(lastBscPipeOwner);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        Y_UNUSED(GetLoadActorAdapterActorId(env, partition, edge));

        const auto error = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            error.GetCode(),
            FormatError(error));

        // A retry after the pipe failure must still be able to finish.
        const auto error2 = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(0u, error2.GetCode(), FormatError(error2));
    }

    Y_UNIT_TEST(ShouldSucceedDeleteWhenPBufferEraseIsOverloaded)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        bool injectOverload = true;
        THashSet<std::pair<TActorId, ui64>> wipeCookies;
        runtime->FilterFunction =
            [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev)
        {
            const ui32 type = ev->GetTypeRewrite();
            if (type == NDDisk::TEvUnregisterPersistentBuffer::EventType) {
                wipeCookies.insert({ev->Sender, ev->Cookie});
                return true;
            }
            if (!injectOverload ||
                type != NDDisk::TEvUnregisterPersistentBufferResult::EventType)
            {
                return true;
            }
            const std::pair<TActorId, ui64> key{
                ev->GetRecipientRewrite(),
                ev->Cookie};
            if (!wipeCookies.contains(key)) {
                return true;
            }
            auto* msg = ev->Get<NDDisk::TEvUnregisterPersistentBufferResult>();
            if (msg->Record.GetStatus() !=
                NKikimrBlobStorage::NDDisk::TReplyStatus::OK)
            {
                return true;
            }
            injectOverload = false;
            msg->Record.SetStatus(
                NKikimrBlobStorage::NDDisk::TReplyStatus::OVERLOADED);
            msg->Record.SetErrorReason("injected overload");
            return true;
        };

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        Y_UNUSED(GetLoadActorAdapterActorId(env, partition, edge));

        // A single OVERLOADED reply is transparently retried by the cleanup
        // actor, so the delete must still succeed on the first call.
        const auto error = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(0u, error.GetCode(), FormatError(error));
    }

    Y_UNIT_TEST(ShouldFailDeleteWhenDDiskDeleteChunksIsUndelivered)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        bool injectUndelivery = true;
        runtime->FilterFunction =
            [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev)
        {
            if (!injectUndelivery) {
                return true;
            }
            if (ev->GetTypeRewrite() !=
                NDDisk::TEvDeleteTabletChunks::EventType)
            {
                return true;
            }
            injectUndelivery = false;
            runtime->Send(
                new IEventHandle(
                    ev->Sender,
                    ev->GetRecipientRewrite(),
                    new NActors::TEvents::TEvUndelivered(
                        NDDisk::TEvDeleteTabletChunks::EventType,
                        NActors::TEvents::TEvUndelivered::Disconnected),
                    0,
                    ev->Cookie),
                nodeId);
            return false;
        };

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        Y_UNUSED(GetLoadActorAdapterActorId(env, partition, edge));

        const auto error = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_REJECTED,
            error.GetCode(),
            FormatError(error));

        const auto error2 = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(0u, error2.GetCode(), FormatError(error2));
    }

    Y_UNIT_TEST(ShouldReplyToConcurrentDeletePartitionRequests)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        auto partition = CreatePartitionTablet(env);

        const TActorId& edge1 = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        const TActorId& edge2 = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        Y_UNUSED(GetLoadActorAdapterActorId(env, partition, edge1));

        auto sendDelete = [&](const TActorId& edge)
        {
            auto request =
                std::make_unique<TEvService::TEvDeletePartitionRequest>();
            runtime->SendToPipe(
                partition,
                edge,
                request.release(),
                0,
                TTestActorSystem::GetPipeConfigWithRetries());
        };

        sendDelete(edge1);
        sendDelete(edge2);

        // Wait on both edges together so pipe ClientConnected on the second
        // edge is consumed instead of crashing an unattended edge actor.
        std::set<TActorId> ids{edge1, edge2};
        THashMap<TActorId, NProto::TError> errors;
        while (errors.size() < 2) {
            auto ev = runtime->WaitForEdgeActorEvent(ids);
            if (ev->GetTypeRewrite() !=
                TEvService::TEvDeletePartitionResponse::EventType)
            {
                continue;
            }
            errors[ev->GetRecipientRewrite()] =
                ev->Get<TEvService::TEvDeletePartitionResponse>()->GetError();
        }

        for (const auto& [actorId, error]: errors) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                0u,
                error.GetCode(),
                FormatError(error) << " from " << actorId);
        }
    }

    Y_UNIT_TEST(ShouldFailDeleteWhenWipeReplyIsLost)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        auto& runtime = env.Runtime;
        runtime->SetLogPriority(
            NKikimrServices::NBS_PARTITION,
            NActors::NLog::PRI_DEBUG);

        bool dropResult = true;
        runtime->FilterFunction =
            [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev)
        {
            if (!dropResult) {
                return true;
            }
            if (ev->GetTypeRewrite() !=
                NDDisk::TEvDeleteTabletChunksResult::EventType)
            {
                return true;
            }
            dropResult = false;
            return false;
        };

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        auto partition = CreatePartitionTablet(env);

        const TActorId& edge = runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        Y_UNUSED(GetLoadActorAdapterActorId(env, partition, edge));

        const auto error = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(
            E_TIMEOUT,
            error.GetCode(),
            FormatError(error));
        UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "timed out");

        const auto error2 = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(0u, error2.GetCode(), FormatError(error2));
    }

    Y_UNIT_TEST(ShouldAnswerStatVolume)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        WaitForTabletBoot(env);

        constexpr ui64 blockCount = 32768;
        constexpr ui32 configVersion = 3;
        auto volumeConfig = CreateVolumeConfig(blockCount, DefaultBlockSize);
        volumeConfig.SetVersion(configVersion);
        volumeConfig.SetStorageMediaKind(DirectMediaKind);
        volumeConfig.SetProjectId("project");
        volumeConfig.SetFolderId("folder");
        volumeConfig.SetCloudId("cloud");

        const auto update = SendUpdateVolumeConfig(env, volumeConfig, 1);
        UNIT_ASSERT(update.GetStatus() == NKikimrBlockStore::OK);
        // The store transaction publishes VolumeConfig after the OK reply.
        env.Sim(TDuration::Seconds(10));

        const auto stat = SendStatVolume(env, 42);
        UNIT_ASSERT_VALUES_EQUAL(42u, stat.Cookie);
        UNIT_ASSERT_C(!HasError(stat.Error), FormatError(stat.Error));
        UNIT_ASSERT_VALUES_EQUAL("test-volume", stat.Volume.GetDiskId());
        UNIT_ASSERT_VALUES_EQUAL(DefaultBlockSize, stat.Volume.GetBlockSize());
        UNIT_ASSERT_VALUES_EQUAL(blockCount, stat.Volume.GetBlocksCount());
        UNIT_ASSERT_VALUES_EQUAL(1u, stat.Volume.GetPartitionsCount());
        UNIT_ASSERT_VALUES_EQUAL(configVersion, stat.Volume.GetConfigVersion());
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui32>(NNbs1CompatApi::NProto::
                                  STORAGE_MEDIA_SSD_DIRECT_MIRROR3OF5_GROUP),
            static_cast<ui32>(stat.Volume.GetStorageMediaKind()));
        UNIT_ASSERT_VALUES_EQUAL("project", stat.Volume.GetProjectId());
        UNIT_ASSERT_VALUES_EQUAL("folder", stat.Volume.GetFolderId());
        UNIT_ASSERT_VALUES_EQUAL("cloud", stat.Volume.GetCloudId());
        UNIT_ASSERT_VALUES_EQUAL(0u, stat.ClientsCount);
    }

    Y_UNIT_TEST(ShouldRejectStatVolumeBeforeVolumeConfig)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        WaitForTabletBoot(env);

        const auto stat = SendStatVolume(env, 42);
        UNIT_ASSERT_VALUES_EQUAL(42u, stat.Cookie);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, stat.Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "volume config is not loaded",
            stat.Error.GetMessage());
    }

    Y_UNIT_TEST(ShouldRejectStatVolumeDuringDelete)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};

        auto scopedService = SetupStorage(env, EWriteMode::DirectWrite);
        const ui64 partition = CreatePartitionTablet(env);

        const TActorId edge = env.Runtime->AllocateEdgeActor(
            env.Settings.ControllerNodeId,
            __FILE__,
            __LINE__);
        const auto deleted = DeletePartition(env, partition, edge);
        UNIT_ASSERT_VALUES_EQUAL_C(0u, deleted.GetCode(), FormatError(deleted));

        // FinishDelete leaves the actor in StateDelete, so this hits
        // HandleStatVolumeDuringDelete.
        const auto stat = SendStatVolume(env, 42);
        UNIT_ASSERT_VALUES_EQUAL(42u, stat.Cookie);
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, stat.Error.GetCode());
        UNIT_ASSERT_VALUES_EQUAL(
            "partition is being deleted",
            stat.Error.GetMessage());
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
