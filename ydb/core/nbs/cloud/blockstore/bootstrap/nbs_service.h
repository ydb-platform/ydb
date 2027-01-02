#pragma once

#include <ydb/core/nbs/cloud/blockstore/config/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/icv2/service/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/nbs_frontend/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/vhost/public.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/public.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/startable.h>
#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor_pool.h>
#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/public.h>

#include <ydb/core/protos/config.pb.h>

#include <library/cpp/logger/log.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <memory>

namespace NYdb::NBS::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct TNbsService: public IStartable
{
    ILoggingServicePtr Logging;
    TLog Log;
    NVhost::IVhostQueueFactoryPtr VhostQueueFactory;
    NVhost::IServerPtr VhostServer;
    TVHostStatsSimplePtr VHostStats;
    NVhost::TVhostCallbacks VhostCallbacks;
    NKikimrConfig::TNbsConfig Config;
    TStorageConfigPtr StorageConfig;
    TExecutorPool ExecutorPool;

    // Shared across all disks for write hand-off deadlines (wall clock).
    const ITimerPtr Timer;
    // Single scheduler thread for the whole NBS service and all partitions.
    const ISchedulerPtr Scheduler;
    INbsBlockStoreFacadePtr BlockStoreFacade;
    NIcV2::IServicePtr Icv2Service;
    ::NMonitoring::TDynamicCounterPtr Counters;

    TNbsService(
        const NKikimrConfig::TNbsConfig& config,
        ::NMonitoring::TDynamicCounterPtr counters);
    ~TNbsService() override;

    void Start() override;
    void Stop() override;

    const NKikimrConfig::TNbsConfig& GetConfig() const;
};

using TNbsServicePtr = std::shared_ptr<TNbsService>;

////////////////////////////////////////////////////////////////////////////////

TNbsServicePtr GetNbsService();

////////////////////////////////////////////////////////////////////////////////
}   // namespace NYdb::NBS::NBlockStore
