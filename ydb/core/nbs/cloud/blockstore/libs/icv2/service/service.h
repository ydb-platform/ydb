#pragma once

#include "public.h"

#include "config.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/public.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/startable.h>
#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/public.h>

#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/public.h>

#include <ydb/library/actors/interconnect/address/interconnect_address.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Incoming ICv2 server. Start once after initialization. Stop is idempotent;
// call it outside callbacks before releasing dependencies.
struct IService: public IStartable
{
    [[nodiscard]] virtual const NInterconnect::TAddress& GetAddress() const = 0;

    // A terminal listener error prevents new inbound connections.
    [[nodiscard]] virtual NProto::TError GetError() const = 0;

    // Safe in callbacks. Call Stop outside callbacks to finish shutdown.
    virtual void RequestStop() = 0;
};

// Requires Enabled and a valid listen address and port. Keep timer, scheduler
// and the data service running until Stop returns.
TResultOrError<IServicePtr> CreateService(
    TNbsIcv2Config config,
    NNbs1CompatApi::NBlockStore::IBlockStorePtr dataService,
    ITimerPtr timer,
    ISchedulerPtr scheduler,
    ILoggingServicePtr logging,
    NMonitoring::TDynamicCountersPtr counters);

}   // namespace NYdb::NBS::NBlockStore::NIcV2
