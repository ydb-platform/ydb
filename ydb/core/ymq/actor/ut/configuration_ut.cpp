#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/helpers.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/ymq/actor/actor.h>
#include <ydb/core/ymq/actor/cfg/cfg.h>
#include <ydb/core/ymq/actor/events.h>
#include <ydb/core/ymq/actor/serviceid.h>
#include <ydb/core/ymq/base/action.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {
    namespace {

        using EFlags = TSqsEvents::TEvGetConfiguration::EFlags;

        const TString UserName = "user";
        const TString QueueName = "queue";
        constexpr ui64 QueueVersion = 1;

        class TNoopReplyCallback final: public IReplyCallback {
            void DoSendReply(const NKikimrClient::TSqsResponse&) override {
            }
        };

        // Some of the actions read the config in the constructor, so they must be created by an actor.
        class TActionLauncher final: public NActors::TActorBootstrapped<TActionLauncher> {
        public:
            explicit TActionLauncher(const NKikimrClient::TSqsRequest& request)
                : Request_(request)
            {
            }

            void Bootstrap() {
                Register(CreateActionActor(Request_, MakeHolder<TNoopReplyCallback>()));
                PassAway();
            }

        private:
            const NKikimrClient::TSqsRequest Request_;
        };

        // A result set of one row, all the columns are optional.
        class TRowBuilder {
        public:
            explicit TRowBuilder(Ydb::ResultSet* result)
                : Result_(result)
                , Row_(result->add_rows())
            {
            }

            TRowBuilder& Bool(const TString& name, bool value) {
                AddValue(name, Ydb::Type::BOOL)->set_bool_value(value);
                return *this;
            }

            TRowBuilder& Uint64(const TString& name, ui64 value) {
                AddValue(name, Ydb::Type::UINT64)->set_uint64_value(value);
                return *this;
            }

            TRowBuilder& Utf8(const TString& name, const TString& value) {
                AddValue(name, Ydb::Type::UTF8)->set_text_value(value);
                return *this;
            }

        private:
            Ydb::Value* AddValue(const TString& name, Ydb::Type::PrimitiveTypeId type) {
                auto* column = Result_->add_columns();
                column->set_name(name);
                column->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(type);
                return Row_->add_items();
            }

            Ydb::ResultSet* Result_;
            Ydb::Value* Row_;
        };

        struct TQueueState {
            Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::SUCCESS;
            bool HasAttributes = true;
            ui64 VisibilityTimeoutMs = 30000;
            size_t AttributesReads = 0;
            bool HoldResponses = false;
            TVector<TActorId> HeldRequests;
        };

        THolder<NKqp::TEvKqp::TEvQueryResponse> MakeAttributesResponse(const TQueueState& state) {
            auto response = MakeHolder<NKqp::TEvKqp::TEvQueryResponse>();
            auto& record = response->Record;
            record.SetYdbStatus(state.Status);
            if (state.Status != Ydb::StatusIds::SUCCESS) {
                return response;
            }
            auto* attributes = record.MutableResponse()->AddYdbResults();
            if (state.HasAttributes) {
                TRowBuilder(attributes)
                    .Bool("ContentBasedDeduplication", false)
                    .Uint64("DelaySeconds", 0)
                    .Bool("FifoQueue", false)
                    .Uint64("MaximumMessageSize", 1024)
                    .Uint64("MessageRetentionPeriod", 60000)
                    .Uint64("ReceiveMessageWaitTime", 0)
                    .Uint64("VisibilityTimeout", state.VisibilityTimeoutMs)
                    .Uint64("ShowDetailedCountersDeadline", 0);
            }
            TRowBuilder(record.MutableResponse()->AddYdbResults())
                .Uint64("CreatedTimestamp", 0)
                .Utf8("Tags", R"({"key":"value"})");
            return response;
        }

        // Answers the queries of queue attributes, fails all the others.
        class TKqpMock final: public NActors::TActor<TKqpMock> {
        public:
            explicit TKqpMock(TQueueState* state)
                : TActor(&TKqpMock::StateFunc)
                , State_(state)
            {
            }

        private:
            STATEFN(StateFunc) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(NKqp::TEvKqp::TEvQueryRequest, Handle);
                }
            }

            void Handle(NKqp::TEvKqp::TEvQueryRequest::TPtr& ev) {
                const TString query = ev->Get()->Record.GetRequest().GetQuery();
                if (!query.Contains("ShowDetailedCountersDeadline")) {
                    auto response = MakeHolder<NKqp::TEvKqp::TEvQueryResponse>();
                    response->Record.SetYdbStatus(Ydb::StatusIds::GENERIC_ERROR);
                    Send(ev->Sender, response.Release());
                    return;
                }
                ++State_->AttributesReads;
                if (State_->HoldResponses) {
                    State_->HeldRequests.push_back(ev->Sender);
                } else {
                    Send(ev->Sender, MakeAttributesResponse(*State_).Release());
                }
            }

            TQueueState* State_;
        };

        class TServiceFixture: public NUnitTest::TBaseFixture {
        public:
            void SetUp(NUnitTest::TTestContext&) override {
                TAppPrepare app;
                SetupBasicServices(Runtime, app, true);
                Runtime.SetLogPriority(NKikimrServices::SQS, NLog::PRI_DEBUG);
                Runtime.RegisterService(NKqp::MakeKqpProxyID(Runtime.GetNodeId()), Runtime.Register(new TKqpMock(&State)));
                Configure(Runtime.GetAppData().SqsConfig);
                Service = Runtime.Register(CreateSqsService());
                Runtime.RegisterService(MakeSqsServiceID(Runtime.GetNodeId()), Service);

                // Bootstrap of the service requests the list of queues.
                NActors::TDispatchOptions options;
                options.FinalEvents.emplace_back(TSqsEvents::EvReadQueuesList);
                UNIT_ASSERT(Runtime.DispatchEvents(options, TDuration::Seconds(10)));
            }

            virtual void Configure(NKikimrConfig::TSqsConfig&) {
            }

            void SendQueuesList(bool topicCreated = true, ui64 version = QueueVersion, ui32 tablesFormat = 1) {
                auto list = MakeHolder<TSqsEvents::TEvQueuesList>();
                auto& queue = list->SortedQueues.emplace_back();
                queue.UserName = UserName;
                queue.QueueName = QueueName;
                queue.CustomName = QueueName;
                queue.TablesFormat = tablesFormat;
                queue.LeaderTabletId = 72075186224037888;
                queue.Version = version;
                queue.ShardsCount = 1;
                queue.TopicCreated = topicCreated;
                Runtime.Send(new IEventHandle(Service, Runtime.AllocateEdgeActor(), list.Release()));
            }

            TActorId RequestConfiguration(ui64 flags) {
                const auto edge = Runtime.AllocateEdgeActor();
                Runtime.Send(new IEventHandle(Service, edge, new TSqsEvents::TEvGetConfiguration("request", UserName, QueueName, flags)));
                return edge;
            }

            THolder<TSqsEvents::TEvConfiguration> GrabConfiguration(const TActorId& edge) {
                auto ev = Runtime.GrabEdgeEvent<TSqsEvents::TEvConfiguration>(edge, TDuration::Seconds(10));
                UNIT_ASSERT(ev);
                return ev->Release();
            }

            THolder<TSqsEvents::TEvConfiguration> GetConfiguration(ui64 flags) {
                auto configuration = GrabConfiguration(RequestConfiguration(flags));
                UNIT_ASSERT(!configuration->Fail);
                UNIT_ASSERT(configuration->QueueExists);
                return configuration;
            }

            void WaitHeldRequests(size_t count) {
                NActors::TDispatchOptions options;
                options.CustomFinalCondition = [&] {
                    return State.HeldRequests.size() >= count;
                };
                UNIT_ASSERT(Runtime.DispatchEvents(options, TDuration::Seconds(10)));
                UNIT_ASSERT_VALUES_EQUAL(State.HeldRequests.size(), count);
            }

            void ClearCache() {
                Runtime.Send(new IEventHandle(Service, Runtime.AllocateEdgeActor(), new TSqsEvents::TEvClearQueueAttributesCache(UserName, QueueName)));
            }

            NActors::TTestBasicRuntime Runtime;
            TQueueState State;
            TActorId Service;
        };

        template <bool EnableQuoting, bool EnableQueueLeader>
        class TQuotingFixture: public TServiceFixture {
            void Configure(NKikimrConfig::TSqsConfig& config) override {
                config.SetEnableQueueLeader(EnableQueueLeader);
                config.MutableQuotingConfig()->SetEnableQuoting(EnableQuoting);
                config.MutableQuotingConfig()->MutableLocalRateLimiterConfig()->MutableRates()->SetStdSendMessageRate(10);
            }
        };

        using TQuotingWithProxyingFixture = TQuotingFixture<true, true>;
        using TQuotingWithoutProxyingFixture = TQuotingFixture<true, false>;
        using TNoQuotingWithoutProxyingFixture = TQuotingFixture<false, false>;

        ui64 GetRequestedFlags(const NKikimrClient::TSqsRequest& request) {
            NActors::TTestBasicRuntime runtime;
            runtime.Initialize(TAppPrepare().Unwrap());
            runtime.GetAppData().SqsConfig.SetRequestTimeoutMs(0);
            const auto edge = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakeSqsServiceID(runtime.GetNodeId()), edge);
            runtime.Register(new TActionLauncher(request));
            auto ev = runtime.GrabEdgeEvent<TSqsEvents::TEvGetConfiguration>(edge, TDuration::Seconds(10));
            UNIT_ASSERT(ev);
            return ev->Get()->Flags;
        }

    } // namespace

    Y_UNIT_TEST_SUITE(QueueConfiguration) {
        Y_UNIT_TEST(QueueActionsRequestAttributesAndTags) {
#define CHECK_ACTION(action)                                                                         \
    {                                                                                                \
        NKikimrClient::TSqsRequest request;                                                          \
        request.SetRequestId(#action);                                                               \
        request.Mutable##action()->MutableAuth()->SetUserName(UserName);                             \
        request.Mutable##action()->SetQueueName(QueueName);                                          \
        const TSqsEvents::TEvGetConfiguration event("", "", "", GetRequestedFlags(request));         \
        UNIT_ASSERT_C(event.AreQueueAttributesNeeded(), #action);                                    \
        UNIT_ASSERT_C(event.AreQueueTagsNeeded(), #action);                                          \
    }

            ENUMERATE_PROXY_ACTIONS(CHECK_ACTION)

#undef CHECK_ACTION
        }

        Y_UNIT_TEST_F(ReturnsOnlyRequestedData, TServiceFixture) {
            SendQueuesList();

            auto configuration = GetConfiguration(0);
            UNIT_ASSERT(!configuration->QueueAttributes);
            UNIT_ASSERT(!configuration->QueueTags);
            UNIT_ASSERT_VALUES_EQUAL(State.AttributesReads, 0);

            configuration = GetConfiguration(EFlags::NeedQueueTags);
            UNIT_ASSERT(!configuration->QueueAttributes);
            UNIT_ASSERT(configuration->QueueTags);
            UNIT_ASSERT_VALUES_EQUAL((*configuration->QueueTags)["key"].GetString(), "value");
            UNIT_ASSERT_VALUES_EQUAL(State.AttributesReads, 1);

            // served from the cache
            configuration = GetConfiguration(EFlags::NeedQueueAttributes);
            UNIT_ASSERT(configuration->QueueAttributes);
            UNIT_ASSERT_VALUES_EQUAL(configuration->QueueAttributes->VisibilityTimeout, TDuration::Seconds(30));
            UNIT_ASSERT(!configuration->QueueTags);
            UNIT_ASSERT_VALUES_EQUAL(State.AttributesReads, 1);
        }

        Y_UNIT_TEST_F(ConcurrentRequestsShareOneRead, TServiceFixture) {
            SendQueuesList();
            State.HoldResponses = true;
            const auto edge1 = RequestConfiguration(EFlags::NeedQueueAttributes);
            const auto edge2 = RequestConfiguration(EFlags::NeedQueueTags);
            WaitHeldRequests(1);
            Runtime.Send(new IEventHandle(State.HeldRequests[0], TActorId(), MakeAttributesResponse(State).Release()));
            UNIT_ASSERT(GrabConfiguration(edge1)->QueueAttributes);
            UNIT_ASSERT(GrabConfiguration(edge2)->QueueTags);
            UNIT_ASSERT_VALUES_EQUAL(State.AttributesReads, 1);
        }

        Y_UNIT_TEST_F(CacheIsClearedAfterChange, TServiceFixture) {
            SendQueuesList();
            UNIT_ASSERT_VALUES_EQUAL(GetConfiguration(EFlags::NeedQueueAttributes)->QueueAttributes->VisibilityTimeout, TDuration::Seconds(30));

            State.VisibilityTimeoutMs = 45000;
            ClearCache();
            UNIT_ASSERT_VALUES_EQUAL(GetConfiguration(EFlags::NeedQueueAttributes)->QueueAttributes->VisibilityTimeout, TDuration::Seconds(45));
            UNIT_ASSERT_VALUES_EQUAL(State.AttributesReads, 2);
        }

        Y_UNIT_TEST_F(ChangeDuringReadIsNotLost, TServiceFixture) {
            SendQueuesList();
            State.HoldResponses = true;
            const auto edge = RequestConfiguration(EFlags::NeedQueueAttributes);
            WaitHeldRequests(1);
            auto obsoleteResponse = MakeAttributesResponse(State);

            State.VisibilityTimeoutMs = 45000;
            ClearCache();
            Runtime.Send(new IEventHandle(State.HeldRequests[0], TActorId(), obsoleteResponse.Release()));
            WaitHeldRequests(2);
            Runtime.Send(new IEventHandle(State.HeldRequests[1], TActorId(), MakeAttributesResponse(State).Release()));
            UNIT_ASSERT_VALUES_EQUAL(GrabConfiguration(edge)->QueueAttributes->VisibilityTimeout, TDuration::Seconds(45));
        }

        Y_UNIT_TEST_F(RecreatedQueue, TServiceFixture) {
            SendQueuesList();
            State.HoldResponses = true;
            const auto edge = RequestConfiguration(EFlags::NeedQueueAttributes);
            WaitHeldRequests(1);

            // the waiting request moves to the new queue
            SendQueuesList(true, QueueVersion + 1);
            WaitHeldRequests(2);
            Runtime.Send(new IEventHandle(State.HeldRequests[1], TActorId(), MakeAttributesResponse(State).Release()));
            const auto configuration = GrabConfiguration(edge);
            UNIT_ASSERT(configuration->QueueAttributes);
            UNIT_ASSERT_VALUES_EQUAL(configuration->QueueVersion, QueueVersion + 1);

            // the answer for the old queue does not affect the new one
            State.VisibilityTimeoutMs = 45000;
            Runtime.Send(new IEventHandle(State.HeldRequests[0], TActorId(), MakeAttributesResponse(State).Release()));
            UNIT_ASSERT_VALUES_EQUAL(GetConfiguration(EFlags::NeedQueueAttributes)->QueueAttributes->VisibilityTimeout, TDuration::Seconds(30));
        }

        Y_UNIT_TEST_F(RemovedQueue, TServiceFixture) {
            SendQueuesList();
            State.HoldResponses = true;
            const auto edge = RequestConfiguration(EFlags::NeedQueueAttributes);
            WaitHeldRequests(1);
            Runtime.Send(new IEventHandle(Service, Runtime.AllocateEdgeActor(), new TSqsEvents::TEvQueuesList()));
            const auto configuration = GrabConfiguration(edge);
            UNIT_ASSERT(!configuration->Fail);
            UNIT_ASSERT(!configuration->QueueExists);
        }

        Y_UNIT_TEST_F(FailedReadOfAttributes, TServiceFixture) {
            const auto check = [&](ui32 tablesFormat, Ydb::StatusIds::StatusCode status, bool hasAttributes, bool queueExists) {
                static ui64 version = QueueVersion;
                SendQueuesList(true, ++version, tablesFormat);
                State.Status = status;
                State.HasAttributes = hasAttributes;
                const auto configuration = GrabConfiguration(RequestConfiguration(EFlags::NeedQueueAttributes));
                UNIT_ASSERT_VALUES_EQUAL(configuration->Fail, queueExists);
                UNIT_ASSERT_VALUES_EQUAL(configuration->QueueExists, queueExists);
            };
            check(1, Ydb::StatusIds::GENERIC_ERROR, true, true);
            check(1, Ydb::StatusIds::SCHEME_ERROR, true, true); // common tables are always expected to exist
            check(1, Ydb::StatusIds::SUCCESS, false, false);
            check(0, Ydb::StatusIds::GENERIC_ERROR, true, true);
            check(0, Ydb::StatusIds::SCHEME_ERROR, true, false); // the tables of the queue are deleted together with it

            // errors are not cached
            State.Status = Ydb::StatusIds::SUCCESS;
            UNIT_ASSERT(GetConfiguration(EFlags::NeedQueueAttributes)->QueueAttributes);
        }

        Y_UNIT_TEST_F(TopicCreatedByAnotherNode, TServiceFixture) {
            const ui64 allFlags = static_cast<ui64>(EFlags::NeedQueueAttributes) | EFlags::NeedQueueTags;

            SendQueuesList(false);
            UNIT_ASSERT(!GetConfiguration(0)->TopicCreated);
            UNIT_ASSERT(!GetConfiguration(allFlags)->TopicCreated);

            SendQueuesList(true);
            UNIT_ASSERT(GetConfiguration(0)->TopicCreated);
            UNIT_ASSERT(GetConfiguration(allFlags)->TopicCreated);

            // a list that was read before the topic creation
            SendQueuesList(false);
            UNIT_ASSERT(GetConfiguration(0)->TopicCreated);
        }

        Y_UNIT_TEST_F(QueueQuoterResources, TServiceFixture) {
            auto& quoting = *Runtime.GetAppData().SqsConfig.MutableQuotingConfig();
            quoting.SetEnableQuoting(true);
            auto& rates = *quoting.MutableLocalRateLimiterConfig()->MutableRates();
            rates.SetStdSendMessageRate(10);
            rates.SetStdReceiveMessageRate(20);
            rates.SetStdDeleteMessageRate(30);
            rates.SetStdChangeMessageVisibilityRate(40);
            rates.SetCreateObjectsRate(1);
            rates.SetDeleteObjectsRate(1);
            rates.SetOtherRequestsRate(1);
            SendQueuesList();

            const auto configuration = GetConfiguration(EFlags::NeedQueueAttributes);
            UNIT_ASSERT(configuration->QuoterResources);
            const auto& resources = configuration->QuoterResources->ActionsResources;
            for (const auto action : {EAction::SendMessage, EAction::SendMessageBatch, EAction::ReceiveMessage, EAction::DeleteMessage,
                    EAction::DeleteMessageBatch, EAction::ChangeMessageVisibility, EAction::ChangeMessageVisibilityBatch}) {
                UNIT_ASSERT_C(resources.contains(action), action);
            }
            UNIT_ASSERT_VALUES_EQUAL(resources.at(EAction::SendMessage).ResourceId, resources.at(EAction::SendMessageBatch).ResourceId);
            UNIT_ASSERT_VALUES_UNEQUAL(resources.at(EAction::SendMessage).ResourceId, resources.at(EAction::ReceiveMessage).ResourceId);

            // the limits do not change while the queue is served by the node
            const auto next = GetConfiguration(EFlags::NeedQueueAttributes);
            UNIT_ASSERT_VALUES_EQUAL(next->QuoterResources->ActionsResources.at(EAction::SendMessage).ResourceId, resources.at(EAction::SendMessage).ResourceId);
        }

        Y_UNIT_TEST_F(QuotasAreLocalWithProxying, TQuotingWithProxyingFixture) {
            SendQueuesList();
            UNIT_ASSERT(!GetConfiguration(EFlags::NeedQueueAttributes)->QueueQuoter);
        }

        Y_UNIT_TEST_F(QuotasAreSharedWithoutProxying, TQuotingWithoutProxyingFixture) {
            SendQueuesList();
            UNIT_ASSERT(GetConfiguration(EFlags::NeedQueueAttributes)->QueueQuoter);
        }

        Y_UNIT_TEST_F(NoSharedQuotasWithoutQuoting, TNoQuotingWithoutProxyingFixture) {
            SendQueuesList();
            UNIT_ASSERT(!GetConfiguration(EFlags::NeedQueueAttributes)->QueueQuoter);
        }

        Y_UNIT_TEST(QueueLeaderOptions) {
            NKikimrConfig::TSqsConfig config;
            UNIT_ASSERT(IsQueueLeaderEnabled(config));
            config.SetEnableQueueLeader(false);
            UNIT_ASSERT(!IsQueueLeaderEnabled(config));
            config.SetEnableQueueMaster(true); // the old option has a priority
            UNIT_ASSERT(IsQueueLeaderEnabled(config));
        }
    } // Y_UNIT_TEST_SUITE(QueueConfiguration)

} // namespace NKikimr::NSQS
