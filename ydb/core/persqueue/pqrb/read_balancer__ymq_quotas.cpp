#include "read_balancer__ymq_quotas.h"

#include <util/generic/algorithm.h>
#include <util/generic/utility.h>

#include <cmath>

namespace NKikimr::NPQ {

std::vector<TYmqQuotas::TResponse> TYmqQuotas::Request(const TRequest& request, TInstant now) {
    if (request.Resource == NKikimrPQ::YMQ_QUOTA_RESOURCE_UNSPECIFIED) {
        // A resource of a newer version. The node uses its local limit if there is no answer,
        // and an answer with zero would mean that the quota is exhausted.
        return {};
    }

    auto [it, inserted] = Buckets.try_emplace(request.Resource);
    auto& bucket = it->second;
    if (inserted) {
        bucket.Tokens = request.Rate;
        bucket.UpdatedAt = now;
    } else {
        Refill(bucket, now);
    }
    bucket.Rate = request.Rate;
    bucket.Tokens = Min(bucket.Tokens, bucket.Rate);

    auto waiter = FindIf(bucket.Waiters, [&](const TWaiter& w) { return w.Sender == request.Sender; });
    if (waiter == bucket.Waiters.end()) {
        waiter = bucket.Waiters.insert(bucket.Waiters.end(), TWaiter{.Sender = request.Sender});
    }
    waiter->Cookie = request.Cookie;
    waiter->Amount = Max<ui64>(request.Amount, 1);
    waiter->Answered = false;
    waiter->Deadline = now + HoldPeriod;

    std::vector<TResponse> responses;
    ProcessBucket(request.Resource, bucket, now, responses);
    return responses;
}

std::vector<TYmqQuotas::TResponse> TYmqQuotas::Process(TInstant now) {
    std::vector<TResponse> responses;
    for (auto& [resource, bucket] : Buckets) {
        ProcessBucket(resource, bucket, now, responses);
    }
    return responses;
}

std::optional<TInstant> TYmqQuotas::GetNextProcessTime() const {
    std::optional<TInstant> result;
    for (const auto& [_, bucket] : Buckets) {
        for (const auto& waiter : bucket.Waiters) {
            if (waiter.Answered) {
                continue;
            }
            TInstant time = waiter.Deadline;
            if (bucket.Rate > 0) {
                const double seconds = Max(0.0, 1.0 - bucket.Tokens) / bucket.Rate;
                time = Min(time, bucket.UpdatedAt + TDuration::MicroSeconds(std::ceil(seconds * 1'000'000)));
            }
            result = result ? Min(*result, time) : time;
        }
    }
    return result;
}

void TYmqQuotas::Refill(TBucket& bucket, TInstant now) {
    if (now > bucket.UpdatedAt) {
        bucket.Tokens = Min(bucket.Rate, bucket.Tokens + (now - bucket.UpdatedAt).SecondsFloat() * bucket.Rate);
        bucket.UpdatedAt = now;
    }
}

void TYmqQuotas::ProcessBucket(NKikimrPQ::EYmqQuotaResource resource, TBucket& bucket, TInstant now, std::vector<TResponse>& responses) {
    Refill(bucket, now);

    size_t active = CountIf(bucket.Waiters, [](const TWaiter& w) { return !w.Answered; });
    std::deque<TWaiter> left;
    for (auto& waiter : bucket.Waiters) {
        if (waiter.Answered) {
            if (now < waiter.Deadline) {
                left.push_back(waiter);
            }
            continue;
        }

        // The quota is divided equally between the nodes that need it now.
        // The epsilon compensates for rounding of the time when the token has to appear.
        const ui64 available = static_cast<ui64>(bucket.Tokens + 1e-6);
        const ui64 amount = Min(waiter.Amount, available, Max<ui64>(available / active, 1));
        --active;
        if (amount > 0) {
            bucket.Tokens = Max(0.0, bucket.Tokens - amount);
        } else if (now < waiter.Deadline) {
            left.push_back(waiter);
            continue;
        } else {
            waiter.Answered = true;
            waiter.Deadline = now + KeepPlacePeriod;
            left.push_back(waiter);
        }
        responses.push_back({.Recipient = waiter.Sender, .Cookie = waiter.Cookie, .Resource = resource, .Amount = amount});
    }
    bucket.Waiters = std::move(left);
}

} // namespace NKikimr::NPQ
