#pragma once

#include <ydb/core/persqueue/events/internal/protos/events.pb.h>
#include <ydb/library/actors/core/actorid.h>

#include <library/cpp/containers/absl/flat_hash_map.h>

#include <util/datetime/base.h>

#include <deque>
#include <optional>
#include <vector>

namespace NKikimr::NPQ {

// Request rate limits of an SQS queue that are shared by all the nodes which process its requests.
//
// A node asks for a portion of quota and spends it locally. If there is no quota, the request is held for
// a short time in the order of arrival and then answered with zero, so that the node knows that the balancer is alive.
// The node keeps its place in the queue if it repeats the request.
class TSqsQuotas {
public:
    static constexpr TDuration HoldPeriod = TDuration::MilliSeconds(100);
    static constexpr TDuration KeepPlacePeriod = TDuration::Seconds(1);

    struct TRequest {
        NActors::TActorId Sender;
        ui64 Cookie = 0;
        NKikimrPQ::ESqsQuotaResource Resource = NKikimrPQ::SQS_QUOTA_RESOURCE_UNSPECIFIED;
        ui64 Rate = 0; // per second
        ui64 Amount = 0;
    };

    struct TResponse {
        NActors::TActorId Recipient;
        ui64 Cookie = 0;
        NKikimrPQ::ESqsQuotaResource Resource = NKikimrPQ::SQS_QUOTA_RESOURCE_UNSPECIFIED;
        ui64 Amount = 0;
    };

    std::vector<TResponse> Request(const TRequest& request, TInstant now);
    std::vector<TResponse> Process(TInstant now);

    // When to call Process, nothing if nobody waits.
    std::optional<TInstant> GetNextProcessTime() const;

private:
    struct TWaiter {
        NActors::TActorId Sender;
        ui64 Cookie = 0;
        ui64 Amount = 0;
        bool Answered = false;
        TInstant Deadline; // of the answer, or of the place in the queue if the request is already answered
    };

    struct TBucket {
        double Rate = 0;
        double Tokens = 0; // not more than for one second
        TInstant UpdatedAt;
        std::deque<TWaiter> Waiters;
    };

    static void Refill(TBucket& bucket, TInstant now);
    static void ProcessBucket(NKikimrPQ::ESqsQuotaResource resource, TBucket& bucket, TInstant now, std::vector<TResponse>& responses);

    absl::flat_hash_map<NKikimrPQ::ESqsQuotaResource, TBucket> Buckets;
};

} // namespace NKikimr::NPQ
