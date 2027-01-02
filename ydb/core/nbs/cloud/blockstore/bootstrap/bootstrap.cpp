#include "bootstrap.h"

#include "nbs_service.h"

#include <ydb/core/nbs/cloud/blockstore/config/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/vhost_stats_simple.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/nbs_frontend/blockstore_facade.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/device_handler.h>
#include <ydb/core/nbs/cloud/blockstore/libs/vhost/server.h>
#include <ydb/core/nbs/cloud/blockstore/libs/vhost/vhost.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/scheduler.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/timer.h>
#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/logging.h>

#include <util/generic/yexception.h>

namespace NYdb::NBS::NBlockStore {

namespace {

////////////////////////////////////////////////////////////////////////////////

TNbsServicePtr NbsService;

NVhost::TServerConfig CreateVhostServerConfig(
    const TStorageConfig& storageConfig)
{
    NVhost::TServerConfig result;
    const auto threadsCount = storageConfig.GetVhostThreadsCount();
    result.ThreadsCount = threadsCount > 0 ? threadsCount : 1;
    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TNbsService::TNbsService(
    const NKikimrConfig::TNbsConfig& config,
    ::NMonitoring::TDynamicCounterPtr counters)
    : Config(config)
    , StorageConfig(
          std::make_shared<TStorageConfig>(Config.GetNbsStorageConfig()))
    , ExecutorPool(StorageConfig->GetThreadPoolSize())
    , Timer(CreateWallClockTimer())
    , Scheduler(CreateScheduler(Timer))
    , Counters(std::move(counters))
{
    TLogSettings logSettings;
    logSettings.FiltrationLevel =
        static_cast<ELogPriority>(Config.GetConsoleLogLevel());
    Logging = CreateLoggingService("console", logSettings);
    Log = Logging->CreateLog("NBS2_SERVICE");

    STORAGE_INFO("TNbsService create with config");

    NVhost::InitVhostLog(Logging);
    VhostQueueFactory = NVhost::CreateVhostQueueFactory();
    VHostStats = std::make_shared<TVHostStatsSimple>();

    auto vhostServerConfig = CreateVhostServerConfig(*StorageConfig);
    STORAGE_INFO("Vhost threads count: " << vhostServerConfig.ThreadsCount);

    VhostServer = NVhost::CreateServer(
        Logging,
        Timer,
        Scheduler,
        VHostStats,
        NVhost::CreateVhostQueueFactory(),
        CreateDefaultDeviceHandlerFactory(),
        std::move(vhostServerConfig),
        VhostCallbacks);

    if (Config.GetNbsFrontendConfig().GetEnabled()) {
        BlockStoreFacade =
            CreateNbsBlockStoreFacade(Logging->CreateLog("NBS2_FRONTEND"));
    }

    const auto& icv2 = Config.GetNbsFrontendConfig().GetIcv2Config();
    if (icv2.GetEnabled()) {
        if (!BlockStoreFacade) {
            ythrow yexception()
                << "IC V2 requires the NBS2 frontend to be enabled";
        }
        auto [service, error] = NIcV2::CreateService(
            NIcV2::TNbsIcv2Config(icv2),
            BlockStoreFacade,
            Timer,
            Scheduler,
            Logging,
            Counters);
        if (HasError(error)) {
            ythrow yexception()
                << "IC V2 failed to start: " << FormatError(error);
        }
        Icv2Service = std::move(service);
    }
}

TNbsService::~TNbsService() = default;

void TNbsService::Start()
{
    STORAGE_INFO("TNbsService start");
    Scheduler->Start();
    VhostServer->Start();
    if (BlockStoreFacade) {
        BlockStoreFacade->Start();
    }
    if (Icv2Service) {
        Icv2Service->Start();
        if (HasError(Icv2Service->GetError())) {
            ythrow yexception() << "IC V2 listener failed: "
                                << FormatError(Icv2Service -> GetError());
        }
    }
}

void TNbsService::Stop()
{
    STORAGE_INFO("TNbsService stop");
    if (Icv2Service) {
        Icv2Service->Stop();
        Icv2Service.reset();
    }
    if (BlockStoreFacade) {
        BlockStoreFacade->Stop();
    }
    VhostServer->Stop();
    Scheduler->Stop();
}

const NKikimrConfig::TNbsConfig& TNbsService::GetConfig() const
{
    return Config;
}

////////////////////////////////////////////////////////////////////////////////

void CreateNbsService(
    const NKikimrConfig::TNbsConfig& config,
    ::NMonitoring::TDynamicCounterPtr counters)
{
    // Ensure existing NbsService (if any) is destroyed BEFORE a new one
    // is constructed to prevent global vhost queue contention.
    NbsService = nullptr;
    NbsService = std::make_shared<TNbsService>(config, std::move(counters));
}

void StartNbsService()
{
    if (NbsService) {
        NbsService->Start();
    }
}

void StopNbsService()
{
    if (NbsService) {
        NbsService->Stop();
    }
}

void StopNbsExecutors()
{
    if (!NbsService) {
        return;
    }

    // Same count the pool was built with, so the rotated vector holds each
    // executor once. GetExecutors(0) indexes an empty pool.
    const ui32 executorCount = NbsService->StorageConfig->GetThreadPoolSize();
    if (executorCount == 0) {
        return;
    }

    for (const auto& executor:
         NbsService->ExecutorPool.GetExecutors(executorCount))
    {
        executor->Stop();
    }
}

NYdb::NBS::NNbs1CompatApi::NBlockStore::IBlockStorePtr
GetNbsFrontendBlockStore()
{
    if (!NbsService || !NbsService->BlockStoreFacade) {
        return {};
    }
    return NbsService->BlockStoreFacade;
}

TNbsServicePtr GetNbsService()
{
    return NbsService;
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore
