#pragma once

#include "config.h"
#include "counters.h"

#include <ydb/core/nbs/cloud/blockstore/libs/service/public.h>

#include <ydb/core/nbs/cloud/storage/core/libs/icv2/request_channel/request_channel.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Forwards incoming read/write/zero requests to the supplied IBlockStore.
// Reads larger than MaxSubRequestSize are rejected with E_REJECTED.
// Route channel request callbacks to HandleRequest before activating channels.
// Keep the service and executor running until Stop returns.
// Stop waits for accepted work, including deferred replies.
// Queued requests fail if the target is gone when execution starts.
// Started storage operations keep their resources alive and finish normally.
struct IDataTarget: public NYdb::NBS::NIcV2::IRequestChannelHandler
{
    ~IDataTarget() override;

    // Rejects new work without waiting or cancelling storage operations.
    // Safe to call from callbacks.
    virtual void RequestStop() = 0;

    // First close the source channels and wait for their WhenClosed futures.
    // Call outside callbacks; waits for accepted work and replies to finish.
    virtual void Stop() = 0;
};

using IDataTargetPtr = std::shared_ptr<IDataTarget>;

// The executor must always enqueue asynchronously. Outstanding scatter-gather
// guards can delay replies in either mode.
TResultOrError<IDataTargetPtr> CreateDataTarget(
    IBlockStorePtr service,
    ITaskQueuePtr executor,
    TDataConfig config,
    TDataPlaneCounters counters);

}   // namespace NYdb::NBS::NBlockStore::NIcV2
