#include "ydb_proxy.h"

#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/public/describer/describer.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/scope.h>

namespace NKikimr::NReplication {

Y_UNIT_TEST_SUITE(LocalYdbProxy) {
    using NTestHelpers::TEnv;

    Y_UNIT_TEST(DescribeConsumerDeadlineWhileWaitingForSchema) {
        TEnv<> env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        const auto proxy = runtime.Register(CreateLocalYdbProxy("/Root"));

        auto previous = runtime.SetRegistrationObserverFunc(
            [proxy](TTestActorRuntimeBase& rt, const TActorId& parent, const TActorId& actor) {
                if (parent == proxy) {
                    rt.EnableScheduleForActor(actor);
                }
            });
        Y_DEFER { runtime.SetRegistrationObserverFunc(std::move(previous)); };

        bool waiting = false;
        auto block = runtime.AddObserver<NPQ::NDescriber::TEvDescribeTopicsResponse>([&](auto& ev) {
            waiting = true;
            ev.Reset();
        });
        auto settings = NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)
            .Deadline(NYdb::TDeadline::AfterDuration(TDuration::Seconds(5)));
        runtime.Send(new IEventHandle(proxy, env.GetSender(),
            new TEvYdbProxy::TEvDescribeConsumerRequest("/Root/topic", "consumer", settings)), 0, /* viaActorSystem */ true);

        const auto response = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeConsumerResponse>(
            env.GetSender(), TDuration::Seconds(10));
        UNIT_ASSERT(waiting);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Result.GetStatus(), NYdb::EStatus::TIMEOUT);
    }

    Y_UNIT_TEST(MissingPartitionConsumerStats) {
        TEnv<> env(true, NTestHelpers::ERuntimeMode::Simulated);
        auto& runtime = env.GetRuntime();
        auto created = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(env.GetYdbProxy(),
            new TEvYdbProxy::TEvCreateTopicRequest("/Root/topic",
                NYdb::NTopic::TCreateTopicSettings().BeginAddConsumer().ConsumerName("consumer").EndAddConsumer()));
        UNIT_ASSERT(created->Get()->Result.IsSuccess());

        bool removed = false;
        auto observer = runtime.AddObserver<TEvPersQueue::TEvStatusResponse>([&](auto& ev) {
            for (auto& part : *ev->Get()->Record.MutablePartResult()) {
                if (part.HasLagsInfo()) {
                    removed = true;
                    part.ClearLagsInfo();
                }
            }
        });
        const auto local = runtime.Register(CreateLocalYdbProxy("/Root"));
        auto request = MakeHolder<TEvYdbProxy::TEvDescribeConsumerRequest>("/Root/topic", "consumer",
            NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true));
        runtime.Send(new IEventHandle(local, env.GetSender(), request.Release()), 0, /* viaActorSystem */ true);
        auto reply = runtime.GrabEdgeEvent<TEvYdbProxy::TEvDescribeConsumerResponse>(env.GetSender());
        UNIT_ASSERT(reply->Get()->Result.IsSuccess());
        UNIT_ASSERT(removed);
        const auto& result = NYdb::TProtoAccessor::GetProto(reply->Get()->Result.GetConsumerDescription());
        UNIT_ASSERT(!result.consumer().consumer_stats().has_max_committed_time_lag());
    }

    Y_UNIT_TEST(DescribeConsumer) {
        TEnv<> env;
        const auto created = env.Send<TEvYdbProxy::TEvCreateTopicResponse>(env.GetYdbProxy(),
            new TEvYdbProxy::TEvCreateTopicRequest("/Root/topic",
                NYdb::NTopic::TCreateTopicSettings().BeginAddConsumer().ConsumerName("consumer").EndAddConsumer()));
        UNIT_ASSERT(created->Get()->Result.IsSuccess());

        const auto local = env.GetRuntime().Register(CreateLocalYdbProxy("/Root"));
        auto describe = [&](const NYdb::NTopic::TDescribeConsumerSettings& settings) {
            return env.Send<TEvYdbProxy::TEvDescribeConsumerResponse>(local,
                new TEvYdbProxy::TEvDescribeConsumerRequest("/Root/topic", "consumer", settings));
        };
        auto reply = describe({});
        UNIT_ASSERT(reply->Get()->Result.IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Result.GetConsumerDescription().GetConsumer().GetConsumerName(), "consumer");

        reply = describe(NYdb::NTopic::TDescribeConsumerSettings().Deadline(NYdb::TDeadline::Now()));
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Result.GetStatus(), NYdb::EStatus::TIMEOUT);
    }
}

}
