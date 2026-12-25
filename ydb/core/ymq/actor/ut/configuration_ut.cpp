#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/helpers.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/ymq/actor/actor.h>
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

            TRowBuilder& Uint32(const TString& name, ui32 value) {
                AddValue(name, Ydb::Type::UINT32)->set_uint32_value(value);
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
            bool TopicCreated = false;
            size_t AttributesReads = 0;
        };

        // Answers the queries of the queue leader, fails all the others.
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
                auto response = MakeHolder<NKqp::TEvKqp::TEvQueryResponse>();
                auto& record = response->Record;
                record.SetYdbStatus(Ydb::StatusIds::SUCCESS);
                if (query.Contains("ShowDetailedCountersDeadline")) {
                    ++State_->AttributesReads;
                    TRowBuilder(record.MutableResponse()->AddYdbResults())
                        .Bool("ContentBasedDeduplication", false)
                        .Uint64("DelaySeconds", 0)
                        .Bool("FifoQueue", false)
                        .Uint64("MaximumMessageSize", 1024)
                        .Uint64("MessageRetentionPeriod", 60000)
                        .Uint64("ReceiveMessageWaitTime", 0)
                        .Uint64("VisibilityTimeout", 30000)
                        .Uint64("ShowDetailedCountersDeadline", 0);
                    TRowBuilder(record.MutableResponse()->AddYdbResults())
                        .Uint64("CreatedTimestamp", 0)
                        .Bool("TopicCreated", State_->TopicCreated)
                        .Utf8("Tags", R"({"key":"value"})");
                } else if (query.Contains("Partitions,") && !query.Contains("BATCH_SIZE")) {
                    TRowBuilder(record.MutableResponse()->AddYdbResults())
                        .Bool("FifoQueue", false)
                        .Bool("TopicCreated", State_->TopicCreated)
                        .Uint64("Shards", 1)
                        .Uint64("Version", QueueVersion)
                        .Uint32("TablesFormat", 1);
                } else {
                    record.SetYdbStatus(Ydb::StatusIds::GENERIC_ERROR);
                }
                Send(ev->Sender, response.Release());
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
                Service = Runtime.Register(CreateSqsService());
                Runtime.RegisterService(MakeSqsServiceID(Runtime.GetNodeId()), Service);

                // Bootstrap of the service requests the list of queues.
                NActors::TDispatchOptions options;
                options.FinalEvents.emplace_back(TSqsEvents::EvReadQueuesList);
                UNIT_ASSERT(Runtime.DispatchEvents(options, TDuration::Seconds(10)));
            }

            void SendQueuesList(bool topicCreated) {
                auto list = MakeHolder<TSqsEvents::TEvQueuesList>();
                auto& queue = list->SortedQueues.emplace_back();
                queue.UserName = UserName;
                queue.QueueName = QueueName;
                queue.CustomName = QueueName;
                queue.TablesFormat = 1;
                queue.Version = QueueVersion;
                queue.ShardsCount = 1;
                queue.TopicCreated = topicCreated;
                Runtime.Send(new IEventHandle(Service, Runtime.AllocateEdgeActor(), list.Release()));
            }

            THolder<TSqsEvents::TEvConfiguration> GetConfiguration(ui64 flags) {
                const auto edge = Runtime.AllocateEdgeActor();
                Runtime.Send(new IEventHandle(Service, edge, new TSqsEvents::TEvGetConfiguration("request", UserName, QueueName, flags)));
                auto ev = Runtime.GrabEdgeEvent<TSqsEvents::TEvConfiguration>(edge, TDuration::Seconds(10));
                UNIT_ASSERT(ev);
                auto configuration = ev->Release();
                UNIT_ASSERT(!configuration->Fail);
                UNIT_ASSERT(configuration->QueueExists);
                return configuration;
            }

            NActors::TTestBasicRuntime Runtime;
            TQueueState State;
            TActorId Service;
        };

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
        Y_UNIT_TEST(FlagsAreComposite) {
            const auto check = [](ui64 flags, bool attributes, bool tags) {
                const TSqsEvents::TEvGetConfiguration request("request", UserName, QueueName, flags);
                UNIT_ASSERT_VALUES_EQUAL_C(request.AreQueueAttributesNeeded(), attributes, flags);
                UNIT_ASSERT_VALUES_EQUAL_C(request.AreQueueTagsNeeded(), tags, flags);
            };
            check(0, false, false);
            check(EFlags::NeedQueueLeader, false, false);
            check(EFlags::NeedQueueAttributes, true, false);
            check(EFlags::NeedQueueTags, false, true);
            check(static_cast<ui64>(EFlags::NeedQueueAttributes) | EFlags::NeedQueueTags, true, true);
        }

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

        Y_UNIT_TEST_F(LeaderReturnsOnlyRequestedData, TServiceFixture) {
            SendQueuesList(true);

            auto configuration = GetConfiguration(EFlags::NeedQueueLeader);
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

        Y_UNIT_TEST_F(TopicCreatedByAnotherNode, TServiceFixture) {
            const ui64 allFlags = static_cast<ui64>(EFlags::NeedQueueAttributes) | EFlags::NeedQueueTags;

            SendQueuesList(false);
            UNIT_ASSERT(!GetConfiguration(0)->TopicCreated);
            UNIT_ASSERT(!GetConfiguration(allFlags)->TopicCreated);

            State.TopicCreated = true;
            SendQueuesList(true);
            UNIT_ASSERT(GetConfiguration(0)->TopicCreated);
            UNIT_ASSERT(GetConfiguration(allFlags)->TopicCreated);

            // a list that was read before the topic creation
            SendQueuesList(false);
            UNIT_ASSERT(GetConfiguration(0)->TopicCreated);
        }
    } // Y_UNIT_TEST_SUITE(QueueConfiguration)

} // namespace NKikimr::NSQS
