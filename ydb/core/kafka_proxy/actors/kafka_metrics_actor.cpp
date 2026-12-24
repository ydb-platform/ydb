#include "kafka_metrics_actor.h"
#include "actors.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <library/cpp/cache/cache.h>

#include <library/cpp/monlib/metrics/histogram_collector.h>

namespace NKafka {

    using namespace NActors;

    class TKafkaMetricsActor : public TKafkaExceptionHandler<TKafkaMetricsActor, NActors::TActorBootstrapped<TKafkaMetricsActor>>
    {
        using TBase = TKafkaExceptionHandler<TKafkaMetricsActor, NActors::TActorBootstrapped<TKafkaMetricsActor>>;
    public:
        explicit TKafkaMetricsActor(const TKafkaMetricsSettings& settings)
            : Settings(settings)
        {
        }

        void Bootstrap(const TActorContext&) {
            TBase::Become(&TKafkaMetricsActor::StateWork);
        }

        NStructuredLog::TStructuredMessage LogPrefix() const {
            return YDB_LOG_CREATE_MESSAGE(
                {"actorClassName", "KafkaMetricsActor"},
                {"selfId", SelfId()});
        }

    private:
        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvKafka::TEvUpdateCounter, Handle);
                HFunc(TEvKafka::TEvUpdateHistCounter, Handle);
                HFunc(TEvKafka::TEvGetCountersRequest, Handle);
                HFunc(TEvKafka::TEvGetGroupMemberCounter, Handle);
                HFunc(TEvKafka::TEvCleanupGroupMemberCounter, Handle);
            }
        }

        void Handle(TEvKafka::TEvUpdateCounter::TPtr& ev, const TActorContext& ctx);
        void Handle(TEvKafka::TEvUpdateHistCounter::TPtr& ev, const TActorContext& ctx);
        void Handle(TEvKafka::TEvGetCountersRequest::TPtr& ev, const TActorContext& ctx);
        void Handle(TEvKafka::TEvGetGroupMemberCounter::TPtr& ev, const TActorContext& ctx);
        void Handle(TEvKafka::TEvCleanupGroupMemberCounter::TPtr& ev, const TActorContext& ctx);
        TIntrusivePtr<NMonitoring::TDynamicCounters> GetGroupFromLabels(const TVector<std::pair<TString, TString>>& labels);

    private:
        TKafkaMetricsSettings Settings;
    };

    TIntrusivePtr<NMonitoring::TDynamicCounters> TKafkaMetricsActor::GetGroupFromLabels(const TVector<std::pair<TString, TString>>& labels) {
        YDB_LOG_ENSURE(labels.size() > 1,
            {"labelsSize", labels.size()});
        auto group = Settings.Counters->GetSubgroup(labels[0].first, labels[0].second);
        for (ui32 i = 1; i + 1 < labels.size(); ++i) {
            if (labels[i].second.empty())
                continue;
            group = group->GetSubgroup(labels[i].first, labels[i].second);
        }
        return group;
    }

    void TKafkaMetricsActor::Handle(TEvKafka::TEvUpdateCounter::TPtr& ev, const TActorContext&) {
        auto labels = ev->Get()->Labels;
        auto group = GetGroupFromLabels(labels);
        auto counter = group->GetNamedCounter(labels.back().first, labels.back().second, true);
        *counter += ev->Get()->Delta;
    }

    void TKafkaMetricsActor::Handle(TEvKafka::TEvUpdateHistCounter::TPtr& ev, const TActorContext&) {
        auto labels = ev->Get()->Labels;
        auto group = GetGroupFromLabels(labels);
        auto counter = group->GetNamedHistogram(labels.back().first, labels.back().second,
                                                NMonitoring::ExplicitHistogram({100, 200, 500, 1000, 2000, 5000, 10000, 30000}));
        counter->Collect(ev->Get()->Value, ev->Get()->Count);
    }

    void TKafkaMetricsActor::Handle(TEvKafka::TEvGetGroupMemberCounter::TPtr& ev, const TActorContext&) {
        auto& req = *ev->Get();
        auto group = GetGroupFromLabels(req.Labels);
        auto counter = group->GetExpiringNamedCounter(req.Labels.back().first, req.Labels.back().second, false);
        if (req.MemberCount.has_value()) {
            counter->Set(*req.MemberCount);
        }
        Send(req.ConnectionId, new TEvKafka::TEvSaveGroupMemberCounter(
            std::move(counter), req.GroupId, req.Generation));
    }

    void TKafkaMetricsActor::Handle(TEvKafka::TEvCleanupGroupMemberCounter::TPtr& ev, const TActorContext&) {
        const auto& labels = ev->Get()->Labels;
        if (labels.size() < 2) {
            return;
        }

        size_t groupIndex = labels.size() - 2;
        while (groupIndex > 0 && labels[groupIndex].second.empty()) {
            --groupIndex;
        }

        auto parent = Settings.Counters;
        for (size_t i = 0; i < groupIndex; ++i) {
            if (i != 0 && labels[i].second.empty()) {
                continue;
            }
            parent = parent->FindSubgroup(labels[i].first, labels[i].second);
            if (!parent) {
                return;
            }
        }

        const auto& [name, value] = labels[groupIndex];
        auto group = parent->FindSubgroup(name, value);
        if (group && group->ReadSnapshot().empty()) {
            parent->RemoveSubgroup(name, value);
        }
    }


    void TKafkaMetricsActor::Handle(TEvKafka::TEvGetCountersRequest::TPtr& ev, const TActorContext&) {
        Send(ev->Sender, new TEvKafka::TEvGetCountersResponse{Settings.Counters});
    }

    NActors::IActor* CreateKafkaMetricsActor(const TKafkaMetricsSettings& settings) {
        return new TKafkaMetricsActor(settings);
    }

} // namespace NKafka
