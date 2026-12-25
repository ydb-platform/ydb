#include "queue_quoter.h"

#include "events.h"
#include "log.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/describer/describer.h>
#include <ydb/core/quoter/public/quoter.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/algorithm.h>
#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/utility.h>

#include <cmath>
#include <optional>

namespace NKikimr::NSQS {

namespace {

// The balancer answers in 100 ms even if there is no quota.
constexpr TDuration RESPONSE_TIMEOUT = TDuration::MilliSeconds(300);
// How often to check whether an unavailable balancer has come back.
constexpr TDuration RETRY_PERIOD = TDuration::Seconds(1);
// Unused quota must not be accumulated on the nodes.
constexpr TDuration PORTION_TTL = TDuration::Seconds(1);
// A portion includes the quota that the node is going to spend during this time.
constexpr TDuration PREFETCH_WINDOW = TDuration::MilliSeconds(100);

constexpr TDuration CLEANUP_PERIOD = TDuration::Minutes(1);
constexpr TDuration IDLE_TOPIC_TTL = TDuration::Minutes(10);

class TQueueQuoter: public TActorBootstrapped<TQueueQuoter> {
    enum EEv {
        EvCheck = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        EvEnd,
    };

    struct TEvCheck: public NActors::TEventLocal<TEvCheck, EvCheck> {
        TEvCheck(TString topicPath, NKikimrPQ::EYmqQuotaResource resource, TInstant time)
            : TopicPath(std::move(topicPath))
            , Resource(resource)
            , Time(time)
        {
        }

        const TString TopicPath;
        const NKikimrPQ::EYmqQuotaResource Resource;
        const TInstant Time;
    };

    struct TWaiter {
        TActorId Sender;
        TInstant Deadline;
    };

    struct TResource {
        ui32 Rate = 0;
        TDeque<TWaiter> Waiters;

        // The portion received from the balancer
        ui64 Tokens = 0;
        TInstant TokensDeadline;

        // The running request to the balancer
        TInstant RequestedAt;
        ui64 Cookie = 0; // zero while the balancer is being resolved

        // The local limit that is used while the balancer is unavailable
        bool Local = false;
        double LocalTokens = 0;
        TInstant LocalTokensUpdatedAt;
        TInstant RetryAt;

        // Consumption for the last full window and for the current one
        ui64 LastConsumed = 0;
        ui64 Consumed = 0;
        TInstant WindowStart;

        TInstant NextCheck;
    };

    struct TTopic {
        TString Database;
        ui64 BalancerTabletId = 0;
        bool Resolving = false;
        TInstant LastAccess;
        THashMap<NKikimrPQ::EYmqQuotaResource, TResource, THash<int>> Resources;
    };

    struct TRequestKey {
        TString TopicPath;
        NKikimrPQ::EYmqQuotaResource Resource;
    };

public:
    explicit TQueueQuoter(TIntrusivePtr<TMonitoringCounters> counters)
        : Counters_(std::move(counters))
    {
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SQS_ACTOR;
    }

    void Bootstrap() {
        Become(&TQueueQuoter::StateWork);
        Schedule(CLEANUP_PERIOD, NActors::NewEvent<TEvWakeup>());
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TSqsEvents::TEvQueueQuotaRequest, Handle);
            hFunc(TEvPQ::TEvYmqQuotaResponse, Handle);
            hFunc(NPQ::NDescriber::TEvDescribeTopicsResponse, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(TEvCheck, Handle);
            cFunc(TEvWakeup::EventType, Cleanup);
            cFunc(TEvPoisonPill::EventType, PassAway);
        }
    }

    void PassAway() override {
        Send(MakePipePerNodeCacheID(false), NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
        TActorBootstrapped::PassAway();
    }

    void Handle(TSqsEvents::TEvQueueQuotaRequest::TPtr& ev) {
        const auto& request = *ev->Get();
        const TInstant now = TActivationContext::Now();
        auto& topic = Topics_[request.TopicPath];
        topic.Database = request.Database;
        topic.LastAccess = now;
        auto& resource = topic.Resources[request.Resource];
        resource.Rate = request.Rate;
        resource.Waiters.push_back({.Sender = ev->Sender, .Deadline = request.Timeout == TDuration::Max() ? TInstant::Max() : now + request.Timeout});
        Process(request.TopicPath, topic, request.Resource, resource, now);
    }

    void Handle(TEvPQ::TEvYmqQuotaResponse::TPtr& ev) {
        const auto it = Requests_.find(ev->Cookie);
        if (it == Requests_.end()) {
            return; // too late, the quota will be requested again
        }
        const TRequestKey key = std::move(it->second);
        Requests_.erase(it);

        const TInstant now = TActivationContext::Now();
        auto& topic = Topics_.at(key.TopicPath);
        auto& resource = topic.Resources.at(key.Resource);
        resource.RequestedAt = TInstant::Zero();
        resource.Cookie = 0;
        if (resource.Local) {
            resource.Local = false;
            LOG_SQS_INFO("Shared quota of [" << key.TopicPath << "] is available again");
        }
        ExpirePortion(resource, now);
        resource.Tokens += ev->Get()->Record.GetAmount();
        resource.TokensDeadline = now + PORTION_TTL;
        Process(key.TopicPath, topic, key.Resource, resource, now);
    }

    void Handle(NPQ::NDescriber::TEvDescribeTopicsResponse::TPtr& ev) {
        const TInstant now = TActivationContext::Now();
        for (const auto& [topicPath, info] : ev->Get()->Topics) {
            const auto it = Topics_.find(topicPath);
            if (it == Topics_.end()) {
                continue;
            }
            auto& topic = it->second;
            topic.Resolving = false;
            if (info.Status == NPQ::NDescriber::EStatus::Success && info.Info) {
                topic.BalancerTabletId = info.Info->Description.GetBalancerTabletID();
            }
            if (topic.BalancerTabletId) {
                TabletToTopic_[topic.BalancerTabletId] = topicPath;
            } else {
                LOG_SQS_WARN("Failed to describe topic [" << topicPath << "] to get its shared quota: " << NPQ::NDescriber::Description(topicPath, info.Status));
            }
            for (auto& [resourceId, resource] : topic.Resources) {
                if (!resource.RequestedAt) {
                    continue;
                }
                if (topic.BalancerTabletId) {
                    resource.RequestedAt = TInstant::Zero();
                } else {
                    SwitchToLocalLimit(topicPath, resource, now);
                }
                Process(topicPath, topic, resourceId, resource, now);
            }
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        const auto topicPath = TabletToTopic_.find(ev->Get()->TabletId);
        if (topicPath == TabletToTopic_.end()) {
            return;
        }
        const TInstant now = TActivationContext::Now();
        auto& topic = Topics_.at(topicPath->second);
        for (auto& [resourceId, resource] : topic.Resources) {
            if (resource.Cookie) {
                SwitchToLocalLimit(topicPath->second, resource, now);
                Process(topicPath->second, topic, resourceId, resource, now);
            }
        }
    }

    void Handle(TEvCheck::TPtr& ev) {
        const auto topic = Topics_.find(ev->Get()->TopicPath);
        if (topic == Topics_.end()) {
            return;
        }
        auto& resource = topic->second.Resources.at(ev->Get()->Resource);
        if (resource.NextCheck == ev->Get()->Time) { // otherwise there is a newer check
            resource.NextCheck = TInstant::Zero();
            Process(topic->first, topic->second, ev->Get()->Resource, resource, Max(TActivationContext::Now(), ev->Get()->Time));
        }
    }

    // Does everything that is possible at the moment and schedules the next check.
    void Process(const TString& topicPath, TTopic& topic, NKikimrPQ::EYmqQuotaResource resourceId, TResource& resource, TInstant now) {
        if (resource.RequestedAt && now >= resource.RequestedAt + RESPONSE_TIMEOUT) {
            SwitchToLocalLimit(topicPath, resource, now);
        }
        ExpirePortion(resource, now);

        while (!resource.Waiters.empty() && TakeToken(resource, now)) {
            Reply(resource, TEvQuota::TEvClearance::EResult::Success);
        }
        // All the waiters have the same timeout, so the first one is the oldest.
        while (!resource.Waiters.empty() && now >= resource.Waiters.front().Deadline) {
            Reply(resource, TEvQuota::TEvClearance::EResult::Deadline);
        }

        RequestPortionIfNeeded(topicPath, topic, resourceId, resource, now);
        ScheduleCheck(topicPath, resourceId, resource, now);
    }

    void Reply(TResource& resource, TEvQuota::TEvClearance::EResult result) {
        Send(resource.Waiters.front().Sender, NActors::NewEvent<TEvQuota::TEvClearance>(result));
        resource.Waiters.pop_front();
    }

    static void ExpirePortion(TResource& resource, TInstant now) {
        if (now >= resource.TokensDeadline) {
            resource.Tokens = 0;
        }
    }

    static bool TakeToken(TResource& resource, TInstant now) {
        if (resource.Tokens > 0) {
            --resource.Tokens;
        } else if (resource.Local) {
            if (now > resource.LocalTokensUpdatedAt) {
                const double income = (now - resource.LocalTokensUpdatedAt).SecondsFloat() * resource.Rate;
                resource.LocalTokens = Min<double>(resource.Rate, resource.LocalTokens + income);
                resource.LocalTokensUpdatedAt = now;
            }
            if (resource.LocalTokens + 1e-6 < 1) {
                return false;
            }
            resource.LocalTokens = Max(0.0, resource.LocalTokens - 1);
        } else {
            return false;
        }

        RollConsumptionWindow(resource, now);
        ++resource.Consumed;
        return true;
    }

    static void RollConsumptionWindow(TResource& resource, TInstant now) {
        if (now >= resource.WindowStart + PREFETCH_WINDOW) {
            resource.LastConsumed = now < resource.WindowStart + 2 * PREFETCH_WINDOW ? resource.Consumed : 0;
            resource.Consumed = 0;
            resource.WindowStart = now;
        }
    }

    void SwitchToLocalLimit(const TString& topicPath, TResource& resource, TInstant now) {
        if (!resource.Local) {
            resource.Local = true;
            LOG_SQS_WARN("Shared quota of [" << topicPath << "] is unavailable, use the local limit");
            INC_COUNTER(Counters_, QueueQuotaLocalLimitSwitches);
        }
        Requests_.erase(resource.Cookie);
        resource.Cookie = 0;
        resource.RequestedAt = TInstant::Zero();
        resource.RetryAt = now + RETRY_PERIOD;
    }

    void RequestPortionIfNeeded(const TString& topicPath, TTopic& topic, NKikimrPQ::EYmqQuotaResource resourceId, TResource& resource, TInstant now) {
        if (resource.RequestedAt) {
            return;
        }
        RollConsumptionWindow(resource, now);
        const ui64 prefetch = resource.LastConsumed;
        if (resource.Local ? now < resource.RetryAt : resource.Waiters.empty() && resource.Tokens >= (prefetch + 1) / 2) {
            return;
        }

        resource.RequestedAt = now;
        if (!topic.BalancerTabletId) {
            if (!topic.Resolving) {
                topic.Resolving = true;
                Register(NPQ::NDescriber::CreateDescriberActor(SelfId(), topic.Database, {topicPath}, {.EnableRelativePaths = false}));
            }
            return;
        }

        resource.Cookie = ++LastCookie_;
        Requests_.emplace(resource.Cookie, TRequestKey{.TopicPath = topicPath, .Resource = resourceId});
        const ui64 amount = Max<ui64>(resource.Waiters.size() + prefetch, 1);
        Send(
            MakePipePerNodeCacheID(false),
            NActors::NewEvent<TEvPipeCache::TEvForward>(NActors::NewEvent<TEvPQ::TEvYmqQuotaRequest>(resourceId, resource.Rate, amount), topic.BalancerTabletId, true),
            IEventHandle::FlagTrackDelivery,
            resource.Cookie
        );
    }

    void ScheduleCheck(const TString& topicPath, NKikimrPQ::EYmqQuotaResource resourceId, TResource& resource, TInstant now) {
        TInstant time = TInstant::Max();
        if (resource.RequestedAt) {
            time = resource.RequestedAt + RESPONSE_TIMEOUT;
        }
        if (!resource.Waiters.empty()) {
            time = Min(time, resource.Waiters.front().Deadline);
            if (resource.Local && resource.Rate) {
                const double seconds = Max(0.0, 1 - resource.LocalTokens) / resource.Rate;
                time = Min(time, now + TDuration::MicroSeconds(std::ceil(seconds * 1'000'000)));
            }
        }
        if (time == TInstant::Max() || (resource.NextCheck && resource.NextCheck <= time)) {
            return;
        }
        time = Max(time, now + TDuration::MilliSeconds(1));
        resource.NextCheck = time;
        Schedule(time - now, NActors::NewEvent<TEvCheck>(topicPath, resourceId, time));
    }

    void Cleanup() {
        const TInstant now = TActivationContext::Now();
        for (auto it = Topics_.begin(); it != Topics_.end();) {
            auto& topic = it->second;
            const bool busy = topic.Resolving || AnyOf(topic.Resources, [](const auto& r) { return r.second.RequestedAt || !r.second.Waiters.empty(); });
            if (busy || now < topic.LastAccess + IDLE_TOPIC_TTL) {
                ++it;
                continue;
            }
            if (topic.BalancerTabletId) {
                Send(MakePipePerNodeCacheID(false), NActors::NewEvent<TEvPipeCache::TEvUnlink>(topic.BalancerTabletId));
                TabletToTopic_.erase(topic.BalancerTabletId);
            }
            Topics_.erase(it++);
        }
        Schedule(CLEANUP_PERIOD, NActors::NewEvent<TEvWakeup>());
    }

private:
    const TIntrusivePtr<TMonitoringCounters> Counters_;
    THashMap<TString, TTopic> Topics_; // topic path -> state, the path is unique for a version of a queue
    THashMap<ui64, TString> TabletToTopic_;
    THashMap<ui64, TRequestKey> Requests_; // cookie -> request
    ui64 LastCookie_ = 0;
};

} // namespace

TMaybe<TQueueQuota> GetQueueQuota(EAction action, bool isFifo, const NKikimrConfig::TSqsConfig& config) {
    const auto& rates = config.GetQuotingConfig().GetLocalRateLimiterConfig().GetRates();
    switch (action) {
        case EAction::SendMessage:
        case EAction::SendMessageBatch:
            return TQueueQuota{NKikimrPQ::YMQ_QUOTA_RESOURCE_SEND_MESSAGE, isFifo ? rates.GetFifoSendMessageRate() : rates.GetStdSendMessageRate()};
        case EAction::ReceiveMessage:
            return TQueueQuota{NKikimrPQ::YMQ_QUOTA_RESOURCE_RECEIVE_MESSAGE, isFifo ? rates.GetFifoReceiveMessageRate() : rates.GetStdReceiveMessageRate()};
        case EAction::DeleteMessage:
        case EAction::DeleteMessageBatch:
            return TQueueQuota{NKikimrPQ::YMQ_QUOTA_RESOURCE_DELETE_MESSAGE, isFifo ? rates.GetFifoDeleteMessageRate() : rates.GetStdDeleteMessageRate()};
        case EAction::ChangeMessageVisibility:
        case EAction::ChangeMessageVisibilityBatch:
            return TQueueQuota{NKikimrPQ::YMQ_QUOTA_RESOURCE_CHANGE_MESSAGE_VISIBILITY, isFifo ? rates.GetFifoChangeMessageVisibilityRate() : rates.GetStdChangeMessageVisibilityRate()};
        default:
            return Nothing();
    }
}

IActor* CreateQueueQuoter(TIntrusivePtr<TMonitoringCounters> counters) {
    return new TQueueQuoter(std::move(counters));
}

} // namespace NKikimr::NSQS
