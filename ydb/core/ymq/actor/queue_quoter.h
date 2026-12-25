#pragma once
#include <ydb/core/ymq/actor/cfg/defs.h>
#include <ydb/core/ymq/base/action.h>
#include <ydb/core/ymq/base/counters.h>
#include <ydb/core/persqueue/events/internal/protos/events.pb.h>

#include <ydb/library/actors/core/actor.h>

#include <util/generic/maybe.h>

namespace NKikimr::NSQS {

struct TQueueQuota {
    NKikimrPQ::ESqsQuotaResource Resource = NKikimrPQ::SQS_QUOTA_RESOURCE_UNSPECIFIED;
    ui32 Rate = 0; // requests per second
};

// Returns nothing if the action is not limited per queue.
TMaybe<TQueueQuota> GetQueueQuota(EAction action, bool isFifo, const NKikimrConfig::TSqsConfig& config);

// Creates an actor that gives out quota for requests to queues of the node, see TSqsEvents::TEvQueueQuotaRequest.
// The quota of a queue is shared between the nodes by the read balancer of its topic. A node takes it by portions.
// If the balancer is unavailable, the node limits the requests by itself.
IActor* CreateQueueQuoter(TIntrusivePtr<TMonitoringCounters> counters);

} // namespace NKikimr::NSQS
