#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/quoter/public/quoter.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/ymq/actor/events.h>
#include <ydb/core/ymq/actor/queue_quoter.h>

#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {
    namespace {

        using EResult = TEvQuota::TEvClearance::EResult;

        constexpr ui64 BalancerTabletId = 72075186224037900;
        constexpr auto SendResource = NKikimrPQ::YMQ_QUOTA_RESOURCE_SEND_MESSAGE;

        struct TBalancerState {
            enum class EMode {
                Grant,  // give out everything that is requested while Quota is not exhausted
                Silent, // an old version that does not know the event
                Dead,
            };

            EMode Mode = EMode::Grant;
            bool TopicExists = true;
            ui64 Quota = Max<ui64>();
            size_t Describes = 0;
            size_t Requests = 0;
            ui64 LastAmount = 0;
            ui64 Granted = 0;
            TDuration GrantDelay = TDuration::MilliSeconds(1);
        };

        // Scheme cache, pipe cache and the balancer of the topic
        class TEnvironmentMock final: public NActors::TActor<TEnvironmentMock> {
        public:
            explicit TEnvironmentMock(TBalancerState* state)
                : TActor(&TEnvironmentMock::StateFunc)
                , State_(state)
            {
            }

        private:
            STATEFN(StateFunc) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvTxProxySchemeCache::TEvNavigateKeySet, Handle);
                    hFunc(TEvPipeCache::TEvForward, Handle);
                }
            }

            void Handle(TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
                using TNavigate = NSchemeCache::TSchemeCacheNavigate;
                ++State_->Describes;
                auto request = ev->Get()->Request;
                for (auto& entry : request->ResultSet) {
                    if (!State_->TopicExists) {
                        entry.Status = TNavigate::EStatus::PathErrorUnknown;
                        continue;
                    }
                    entry.Status = TNavigate::EStatus::Ok;
                    entry.Kind = TNavigate::EKind::KindTopic;
                    auto info = MakeIntrusive<TNavigate::TPQGroupInfo>();
                    info->Description.SetBalancerTabletID(BalancerTabletId);
                    entry.PQGroupInfo = info;
                }
                Send(ev->Sender, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request));
            }

            void Handle(TEvPipeCache::TEvForward::TPtr& ev) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->TabletId, BalancerTabletId);
                const auto* request = dynamic_cast<const TEvPQ::TEvYmqQuotaRequest*>(ev->Get()->Ev.Get());
                UNIT_ASSERT(request);
                ++State_->Requests;
                State_->LastAmount = request->Record.GetAmount();
                switch (State_->Mode) {
                    case TBalancerState::EMode::Grant: {
                        const ui64 amount = Min(State_->Quota, request->Record.GetAmount());
                        State_->Quota -= amount;
                        State_->Granted += amount;
                        // the balancer holds a request without quota
                        TActivationContext::Schedule(amount ? State_->GrantDelay : TDuration::MilliSeconds(100),
                            new IEventHandle(ev->Sender, SelfId(), new TEvPQ::TEvYmqQuotaResponse(request->Record.GetResource(), amount), 0, ev->Cookie));
                        break;
                    }
                    case TBalancerState::EMode::Silent:
                        break;
                    case TBalancerState::EMode::Dead:
                        Send(ev->Sender, new TEvPipeCache::TEvDeliveryProblem(BalancerTabletId, true));
                        break;
                }
            }

            TBalancerState* State_;
        };

        class TQuoterFixture: public NUnitTest::TBaseFixture {
        public:
            void SetUp(NUnitTest::TTestContext&) override {
                Runtime.Initialize(TAppPrepare().Unwrap());
                Runtime.SetLogPriority(NKikimrServices::SQS, NLog::PRI_DEBUG);
                Runtime.UpdateCurrentTime(TInstant::Now()); // the time of the runtime starts from zero
                const auto mock = Runtime.Register(new TEnvironmentMock(&State));
                Runtime.RegisterService(MakeSchemeCacheID(), mock);
                Runtime.RegisterService(MakePipePerNodeCacheID(false), mock);
                Counters = MakeIntrusive<TMonitoringCounters>(Runtime.GetAppData().SqsConfig, CountersRoot);
                Quoter = Runtime.Register(CreateQueueQuoter(Counters));
                Runtime.EnableScheduleForActor(Quoter);
                Runtime.EnableScheduleForActor(mock);
                NActors::TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap);
                Runtime.DispatchEvents(options, TDuration::Seconds(1));
            }

            TActorId Request(ui32 rate, TDuration timeout = TDuration::Max(), const TString& topic = "/Root/SQS/user/queue/v1/streamImpl") {
                const auto edge = Runtime.AllocateEdgeActor();
                auto request = MakeHolder<TSqsEvents::TEvQueueQuotaRequest>();
                request->Database = "/Root";
                request->TopicPath = topic;
                request->Resource = SendResource;
                request->Rate = rate;
                request->Timeout = timeout;
                Runtime.Send(new IEventHandle(Quoter, edge, request.Release()));
                return edge;
            }

            EResult Wait(const TActorId& edge, TDuration timeout = TDuration::Seconds(30)) {
                auto ev = Runtime.GrabEdgeEvent<TEvQuota::TEvClearance>(edge, timeout);
                UNIT_ASSERT(ev);
                return ev->Get()->Result;
            }

            NActors::TTestBasicRuntime Runtime;
            TBalancerState State;
            TIntrusivePtr<::NMonitoring::TDynamicCounters> CountersRoot = MakeIntrusive<::NMonitoring::TDynamicCounters>();
            TIntrusivePtr<TMonitoringCounters> Counters;
            TActorId Quoter;
        };

        // Returns the time that is spent for all the requests
        TDuration Consume(TQuoterFixture& f, size_t count, ui32 rate) {
            const TInstant start = f.Runtime.GetCurrentTime();
            for (size_t i = 0; i < count; ++i) {
                UNIT_ASSERT_EQUAL(f.Wait(f.Request(rate)), EResult::Success);
            }
            return f.Runtime.GetCurrentTime() - start;
        }

    } // namespace

    Y_UNIT_TEST_SUITE(QueueQuoter) {
        Y_UNIT_TEST_F(TakesQuotaFromBalancer, TQuoterFixture) {
            TVector<TActorId> edges;
            for (size_t i = 0; i < 10; ++i) {
                edges.push_back(Request(100));
            }
            for (const auto& edge : edges) {
                UNIT_ASSERT_EQUAL(Wait(edge), EResult::Success);
            }
            UNIT_ASSERT_VALUES_EQUAL(State.Describes, 1);
            UNIT_ASSERT_VALUES_EQUAL(State.Requests, 1); // one portion for all
            UNIT_ASSERT_VALUES_EQUAL(State.LastAmount, 10);
        }

        Y_UNIT_TEST_F(RequestsQuotaOnlyForWaiters, TQuoterFixture) {
            Consume(*this, 100, 1000);
            UNIT_ASSERT_VALUES_EQUAL(State.Requests, 100);
            UNIT_ASSERT_VALUES_EQUAL(State.Granted, 100); // nothing is left on the node
        }

        Y_UNIT_TEST_F(RequestsAreBatched, TQuoterFixture) {
            Consume(*this, 1, 1000); // the balancer is resolved
            TVector<TActorId> edges;
            for (size_t i = 0; i < 100; ++i) {
                edges.push_back(Request(1000));
            }
            for (const auto& edge : edges) {
                UNIT_ASSERT_EQUAL(Wait(edge), EResult::Success);
            }
            // the first request goes at once, the others wait for the answer to it
            UNIT_ASSERT_VALUES_EQUAL(State.Requests, 3);
            UNIT_ASSERT_VALUES_EQUAL(State.LastAmount, 99);
            UNIT_ASSERT_VALUES_EQUAL(State.Granted, 101);
        }

        Y_UNIT_TEST_F(IdleQueueDoesNotAskForQuota, TQuoterFixture) {
            Consume(*this, 10, 100);
            Runtime.DispatchEvents({}, TDuration::Seconds(5));
            const size_t requests = State.Requests;
            Runtime.DispatchEvents({}, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(State.Requests, requests);
        }

        Y_UNIT_TEST_F(Throttling, TQuoterFixture) {
            State.Quota = 1;
            UNIT_ASSERT_EQUAL(Wait(Request(1, TDuration::MilliSeconds(150))), EResult::Success);

            const TInstant start = Runtime.GetCurrentTime();
            UNIT_ASSERT_EQUAL(Wait(Request(1, TDuration::MilliSeconds(150))), EResult::Deadline);
            const TDuration duration = Runtime.GetCurrentTime() - start;
            UNIT_ASSERT_GE_C(duration, TDuration::MilliSeconds(150), duration);
            UNIT_ASSERT_LE_C(duration, TDuration::MilliSeconds(300), duration);

            // a request without a deadline waits for quota
            const auto edge = Request(1);
            UNIT_ASSERT(!Runtime.GrabEdgeEvent<TEvQuota::TEvClearance>(edge, TDuration::Seconds(2)));
            State.Quota = 1;
            UNIT_ASSERT_EQUAL(Wait(edge), EResult::Success);
        }

        Y_UNIT_TEST_F(UnusedPortionExpires, TQuoterFixture) {
            Consume(*this, 1, 1000);
            const auto leaveQuotaOnNode = [&] {
                State.Quota = 1;
                State.GrantDelay = TDuration::MilliSeconds(100);
                UNIT_ASSERT_EQUAL(Wait(Request(1000, TDuration::MilliSeconds(50))), EResult::Deadline);
                Runtime.DispatchEvents({}, TDuration::MilliSeconds(60));
                UNIT_ASSERT_VALUES_EQUAL(State.Quota, 0);
            };

            leaveQuotaOnNode();
            UNIT_ASSERT_EQUAL(Wait(Request(1000, TDuration::MilliSeconds(50))), EResult::Success);

            leaveQuotaOnNode();
            Runtime.DispatchEvents({}, TDuration::MilliSeconds(300));
            UNIT_ASSERT_EQUAL(Wait(Request(1000, TDuration::MilliSeconds(50))), EResult::Deadline);
        }

        void LocalLimitTest(TQuoterFixture& f) {
            // the burst of one second and 2 seconds of the rate
            const TDuration duration = Consume(f, 30, 10);
            UNIT_ASSERT_GE_C(duration, TDuration::MilliSeconds(1900), duration);
            UNIT_ASSERT_LE_C(duration, TDuration::MilliSeconds(2600), duration);
            UNIT_ASSERT_VALUES_EQUAL(f.CountersRoot->GetNamedCounter("sensor", "QueueQuotaLocalLimitSwitches", true)->Val(), 1);
            // the balancer is checked from time to time
            UNIT_ASSERT_LE_C(f.State.Requests + f.State.Describes, 12, f.State.Requests + f.State.Describes);

            f.State.Mode = TBalancerState::EMode::Grant;
            f.State.TopicExists = true;
            Consume(f, 30, 10); // enough to notice that the balancer is alive
            const TDuration sharedDuration = Consume(f, 30, 10); // the mock does not limit the rate
            UNIT_ASSERT_LE_C(sharedDuration, TDuration::MilliSeconds(500), sharedDuration);
        }

        Y_UNIT_TEST_F(LocalLimitIfBalancerIsDead, TQuoterFixture) {
            State.Mode = TBalancerState::EMode::Dead;
            LocalLimitTest(*this);
        }

        Y_UNIT_TEST_F(LocalLimitIfBalancerIsSilent, TQuoterFixture) {
            State.Mode = TBalancerState::EMode::Silent;
            LocalLimitTest(*this);
        }

        Y_UNIT_TEST_F(LocalLimitIfTopicIsUnknown, TQuoterFixture) {
            State.TopicExists = false;
            LocalLimitTest(*this);
        }

        Y_UNIT_TEST_F(BalancerRestart, TQuoterFixture) {
            Consume(*this, 10, 1000);
            State.Mode = TBalancerState::EMode::Dead;
            UNIT_ASSERT_LE(Consume(*this, 100, 1000), TDuration::MilliSeconds(200)); // no pause for the clients
            State.Mode = TBalancerState::EMode::Grant;
            Consume(*this, 100, 1000);
        }

        Y_UNIT_TEST_F(TopicsAreIndependent, TQuoterFixture) {
            State.Quota = 0;
            const auto edge1 = Request(10, TDuration::Seconds(1), "/Root/SQS/user/queue1/v1/streamImpl");
            const auto edge2 = Request(10, TDuration::MilliSeconds(200), "/Root/SQS/user/queue2/v1/streamImpl");
            UNIT_ASSERT_EQUAL(Wait(edge2), EResult::Deadline);
            State.Quota = 1;
            UNIT_ASSERT_EQUAL(Wait(edge1), EResult::Success);
        }

        Y_UNIT_TEST(QuotaOfActions) {
            NKikimrConfig::TSqsConfig config;
            auto& rates = *config.MutableQuotingConfig()->MutableLocalRateLimiterConfig()->MutableRates();
            rates.SetStdSendMessageRate(1);
            rates.SetStdReceiveMessageRate(2);
            rates.SetStdDeleteMessageRate(3);
            rates.SetStdChangeMessageVisibilityRate(4);
            rates.SetFifoSendMessageRate(5);
            rates.SetFifoReceiveMessageRate(6);
            rates.SetFifoDeleteMessageRate(7);
            rates.SetFifoChangeMessageVisibilityRate(8);

            const auto check = [&](EAction action, NKikimrPQ::EYmqQuotaResource resource, ui32 stdRate, ui32 fifoRate) {
                for (const bool fifo : {false, true}) {
                    const auto quota = GetQueueQuota(action, fifo, config);
                    UNIT_ASSERT(quota);
                    UNIT_ASSERT_EQUAL_C(quota->Resource, resource, action);
                    UNIT_ASSERT_VALUES_EQUAL_C(quota->Rate, fifo ? fifoRate : stdRate, action);
                }
            };
            check(EAction::SendMessage, NKikimrPQ::YMQ_QUOTA_RESOURCE_SEND_MESSAGE, 1, 5);
            check(EAction::SendMessageBatch, NKikimrPQ::YMQ_QUOTA_RESOURCE_SEND_MESSAGE, 1, 5);
            check(EAction::ReceiveMessage, NKikimrPQ::YMQ_QUOTA_RESOURCE_RECEIVE_MESSAGE, 2, 6);
            check(EAction::DeleteMessage, NKikimrPQ::YMQ_QUOTA_RESOURCE_DELETE_MESSAGE, 3, 7);
            check(EAction::DeleteMessageBatch, NKikimrPQ::YMQ_QUOTA_RESOURCE_DELETE_MESSAGE, 3, 7);
            check(EAction::ChangeMessageVisibility, NKikimrPQ::YMQ_QUOTA_RESOURCE_CHANGE_MESSAGE_VISIBILITY, 4, 8);
            check(EAction::ChangeMessageVisibilityBatch, NKikimrPQ::YMQ_QUOTA_RESOURCE_CHANGE_MESSAGE_VISIBILITY, 4, 8);
            UNIT_ASSERT(!GetQueueQuota(EAction::GetQueueAttributes, false, config));
            UNIT_ASSERT(!GetQueueQuota(EAction::CreateQueue, false, config));
        }
    } // Y_UNIT_TEST_SUITE(QueueQuoter)

} // namespace NKikimr::NSQS
