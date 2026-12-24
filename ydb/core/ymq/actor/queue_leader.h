#pragma once
#include <ydb/core/ymq/actor/cfg/cfg.h>
#include "events.h"
#include "local_rate_limiter_allocator.h"

#include <ydb/library/services/services.pb.h>
#include <ydb/public/lib/value/value.h>
#include <ydb/core/ymq/base/counters.h>

#include <ydb/library/actors/core/actorid.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/ptr.h>
#include <util/generic/vector.h>

namespace NKikimr::NSQS {

class TQueueLeader : public TActorBootstrapped<TQueueLeader> {
    struct TShardInfo;

public:
    TQueueLeader(
        TString userName,
        TString queueName,
        TString folderId,
        TString rootUrl,
        TIntrusivePtr<TQueueCounters> counters,
        TIntrusivePtr<TUserCounters> userCounters,
        const TActorId& schemeCache,
        const TIntrusivePtr<TSqsEvents::TQuoterResourcesForActions>& quoterResourcesForUser,
        bool useCPUOptimization
    );

    void Bootstrap();

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SQS_QUEUE_LEADER_ACTOR;
    }

private:
    STATEFN(StateInit);
    STATEFN(StateWorking);

    void PassAway() override;
    void HandleWakeup(TEvWakeup::TPtr& ev);
    void HandleGetConfigurationWhileIniting(TSqsEvents::TEvGetConfiguration::TPtr& ev);
    void HandleGetConfigurationWhileWorking(TSqsEvents::TEvGetConfiguration::TPtr& ev);
    void HandleActionCounterChanged(TSqsEvents::TEvActionCounterChanged::TPtr& ev);
    void HandleLocalCounterChanged(TSqsEvents::TEvLocalCounterChanged::TPtr& ev);
    void HandleExecuteWhileIniting(TSqsEvents::TEvExecute::TPtr& ev);
    void HandleExecuteWhileWorking(TSqsEvents::TEvExecute::TPtr& ev);
    void HandleExecuted(TSqsEvents::TEvExecuted::TPtr& ev);
    void HandleClearQueueAttributesCache(TSqsEvents::TEvClearQueueAttributesCache::TPtr& ev);

    void BecomeWorking();
    void RequestConfiguration();
    void OnQueueConfiguration(const TSqsEvents::TEvExecuted::TRecord& ev);
    void ScheduleGetConfigurationRetry();
    void Prepare(TSqsEvents::TEvExecute::TPtr& ev);
    void OnQueryPrepared(TSqsEvents::TEvExecute::TPtr& ev, const TSqsEvents::TEvExecuted::TRecord& record);
    void ExecuteRequest(TSqsEvents::TEvExecute::TPtr& ev, const TString& compiled);
    void OnQueryExecuted(TSqsEvents::TEvExecute::TPtr& ev, const TSqsEvents::TEvExecuted::TRecord& record);
    void RemoveCachedRequest(size_t shard, size_t idx);
    void AnswerGetConfiguration(TSqsEvents::TEvGetConfiguration::TPtr& req);
    void AnswerFailed(TSqsEvents::TEvGetConfiguration::TPtr& ev, bool queueRemoved = false);
    void AskQueueAttributes();
    void OnQueueAttributes(const TSqsEvents::TEvExecuted::TRecord& ev);
    void FailRequestsDuringStartProblems();
    void InitQuoterResources();

private:
    TString UserName_;
    TString QueueName_;
    TString FolderId_;
    TString RootUrl_;
    ui64 ShardsCount_ = 0;
    bool IsFifoQueue_ = false;
    bool TopicCreated_ = false;
    ui64 QueueVersion_ = 0;
    ui32 TablesFormat_ = 0;
    TActorId SchemeCache_;
    TIntrusivePtr<TSqsEvents::TQuoterResourcesForActions> QuoterResources_;
    TLocalRateLimiterResource SendMessageQuoterResource_;
    TLocalRateLimiterResource ReceiveMessageQuoterResource_;
    TLocalRateLimiterResource DeleteMessageQuoterResource_;
    TLocalRateLimiterResource ChangeMessageVisibilityQuoterResource_;

    TDuration QueueAttributesCacheTime_ = TDuration::Zero();
    TInstant AttributesUpdateTime_ = TInstant::Zero();
    TMaybe<TSqsEvents::TQueueAttributes> QueueAttributes_;
    TMaybe<NJson::TJsonMap> QueueTags_;

    TIntrusivePtr<TQueueCounters> Counters_;
    TIntrusivePtr<TUserCounters> UserCounters_;

    enum class EQueryState {
        Empty,
        Preparing,
        Cached,
    };

    struct TQuery {
        TString Compiled;
        TVector<TSqsEvents::TEvExecute::TPtr> Deferred;
        EQueryState State = EQueryState::Empty;
    };

    struct TShardInfo {
        TQuery Queries[QUERY_VECTOR_SIZE];
    };
    std::vector<TShardInfo> Shards_;
    bool AskQueueAttributesInProcess_ = false;
    bool UseCPUOptimization_ = false;

    std::vector<TSqsEvents::TEvGetConfiguration::TPtr> GetConfigurationRequests_;
    std::vector<TSqsEvents::TEvExecute::TPtr> ExecuteRequests_;
};

} // namespace NKikimr::NSQS
