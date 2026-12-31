#include <ydb/core/fq/libs/events/events.h>
#include <ydb/core/fq/libs/row_dispatcher/events/data_plane.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/format_handler.h>
#include <ydb/core/fq/libs/row_dispatcher/format_handler/ut/common/ut_common.h>
#include <ydb/core/fq/libs/row_dispatcher/memory/memory_quota.h>
#include <ydb/core/fq/libs/row_dispatcher/topic_session.h>
#include <ydb/core/fq/libs/ydb/ydb.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_task.h>
#include <ydb/core/testlib/actor_helpers.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/helpers.h>

#include <ydb/library/testlib/helpers.h>
#include <ydb/library/testlib/pq_helpers/mock_pq_gateway.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/providers/common/message_stream/async_io/read_actor.h>
#include <ydb/library/yql/providers/pq/gateway/native/yql_pq_gateway.h>
#include <ydb/tests/fq/pq_async_io/ut_helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <yql/essentials/public/purecalc/purecalc.h>

#include <mutex>

namespace NFq::NRowDispatcher::NTests {

namespace {

using namespace NKikimr;
using namespace NYql::NDq;
using namespace NTestUtils;

constexpr ui64 TimeoutBeforeStartSessionSec = 3;
constexpr ui64 GrabTimeoutSec = 4 * TimeoutBeforeStartSessionSec;
static_assert(GrabTimeoutSec <= WAIT_TIMEOUT.Seconds());

class TCountingQuotaManager: public TGuaranteeQuotaManager {
public:
    using TGuaranteeQuotaManager::TGuaranteeQuotaManager;

    bool AllocateQuota(ui64 size, bool isOptional) override {
        std::lock_guard lock(Mutex);
        ++Requests;
        return TGuaranteeQuotaManager::AllocateQuota(size, isOptional);
    }

    void FreeQuota(ui64 size) override {
        std::lock_guard lock(Mutex);
        ++Releases;
        TGuaranteeQuotaManager::FreeQuota(size);
    }

    ui64 GetCurrentQuota() const override {
        std::lock_guard lock(Mutex);
        return TGuaranteeQuotaManager::GetCurrentQuota();
    }

    std::atomic<ui64> Requests = 0;
    std::atomic<ui64> Releases = 0;

private:
    mutable std::mutex Mutex;
};

class TTestCpuQuota: public IDqSchedulableWorkFactory {
public:
    struct TState {
        std::atomic<bool> Allow = false;
        std::atomic<bool> Executing = false;
        std::atomic<ui32> Attempts = 0;
        TActorId Observer;
        TDuration Delay = TDuration::Hours(1);
    };

    std::shared_ptr<TState> State = std::make_shared<TState>();

    class TWork: public IDqSchedulableWork {
    public:
        explicit TWork(std::shared_ptr<TState> state)
            : State(std::move(state))
        {
        }

        std::optional<TDuration> TryStartExecution(TMonotonic) override {
            ++State->Attempts;
            if (!State->Allow) {
                TActivationContext::Send(State->Observer, std::make_unique<NActors::TEvents::TEvPing>());
                return State->Delay;
            }
            UNIT_ASSERT(!State->Executing.exchange(true));
            return std::nullopt;
        }

        void StopExecution() override {
            State->Executing = false;
        }

        void NotifyResumed(bool) override {
        }

        void RegisterForResume(const TActorId&) override {
        }

        TWorkScope GetWorkScope() const override {
            return {};
        }

    private:
        std::shared_ptr<TState> State;
    };

    std::unique_ptr<IDqSchedulableWork> CreateSchedulableWork() override {
        return std::make_unique<TWork>(State);
    }

    TWorkScope GetWorkScope() const override {
        return {};
    }
};

template <bool MockTopicSession>
class TFixture: public NTests::TBaseFixture {
public:
    using TBase = NTests::TBaseFixture;

public:
    TFixture()
        : FunctionRegistry(NKikimr::NMiniKQL::CreateFunctionRegistry(&PrintBackTrace, NKikimr::NMiniKQL::CreateBuiltinRegistry(), false, {}))
    {
    }

    void SetUp(NUnitTest::TTestContext& ctx) override {
        TBase::SetUp(ctx);

        ReadActorId1 = Runtime.AllocateEdgeActor();
        ReadActorId2 = Runtime.AllocateEdgeActor();
        ReadActorId3 = Runtime.AllocateEdgeActor();
        RowDispatcherActorId = Runtime.AllocateEdgeActor();
    }

    void Init(const TString& topicPath, ui64 maxSessionUsedMemory = std::numeric_limits<ui64>::max(),
        ui64 timeoutBeforeStartSessionSec = TimeoutBeforeStartSessionSec, const TDuration& compileResponseDelay = {},
        ui64 batchCreationTimeoutMs = 100)
    {
        TopicPath = topicPath;
        Config.SetTimeoutBeforeStartSessionSec(timeoutBeforeStartSessionSec);
        Config.SetMaxSessionUsedMemory(maxSessionUsedMemory);
        Config.SetSendStatusPeriodSec(2);
        Config.SetWithoutConsumer(false);
        Config.MutableJsonParser()->SetBatchCreationTimeoutMs(batchCreationTimeoutMs);

        auto credFactory = NKikimr::CreateYdbCredentialsProviderFactory;
        auto yqSharedResources =
            NFq::TYqSharedResources::Cast(NFq::CreateYqSharedResourcesImpl({}, credFactory, MakeIntrusive<NMonitoring::TDynamicCounters>()));
        NYql::IStructuredTokenCredentialsFactory::TPtr credentialsFactory = NYql::CreateStructuredTokenCredentialsFactory();

        NYql::TPqGatewayServices pqServices(
            yqSharedResources->UserSpaceYdbDriver, nullptr, credentialsFactory, std::make_shared<NYql::TPqGatewayConfig>(), nullptr);

        CompileNotifier = Runtime.AllocateEdgeActor();
        const auto compileServiceActorId = Runtime.Register(CreatePurecalcCompileServiceMock(CompileNotifier, compileResponseDelay));

        if constexpr (MockTopicSession) {
            PqGatewayNotifier = Runtime.AllocateEdgeActor();
            MockPqGateway = CreateMockPqGateway({ .Runtime = &Runtime, .Notifier = PqGatewayNotifier });
        }

        TopicSession = Runtime.Register(NewTopicSession("read_group", topicPath, GetDefaultPqEndpoint(), GetDefaultPqDatabase(),
            TRowDispatcherSettings(Config).SetMemoryQuotaManager(MemoryQuotaManager), FunctionRegistry.Get(), RowDispatcherActorId,
            compileServiceActorId, 0, Driver, CredentialsProviderFactory, RowDispatcherCounters, MakeIntrusive<NMonitoring::TDynamicCounters>(),
            !MockTopicSession ? CreatePqNativeGateway(pqServices) : MockPqGateway, 16000000, true, WorkFactory)
                                            .release());
        Runtime.EnableScheduleForActor(TopicSession);
    }

    void StartSession(TActorId readActorId, const NYql::NPq::NProto::TDqPqTopicSource& source, TMaybe<ui64> readOffset = Nothing(),
        bool expectedError = false, ui64 generation = 17) {
        std::map<ui32, ui64> readOffsets;
        if (readOffset) {
            readOffsets[PartitionId] = *readOffset;
        }
        auto event = new NFq::TEvRowDispatcher::TEvStartSession(source, { PartitionId }, "Token", readOffsets, 0,   // StartingMessageTimestamp;
            "QueryId");
        ClientGenerations[readActorId] = generation;
        Runtime.Send(new IEventHandle(TopicSession, readActorId, event, 0, generation));

        const auto& predicate = source.GetPredicate();
        if (predicate && !expectedError) {
            // Wait predicate compilation
            const auto ping = Runtime.GrabEdgeEvent<NActors::TEvents::TEvPing>(CompileNotifier);
            UNIT_ASSERT_C(ping, "Compilation is not performed for predicate: " << predicate);
        }

        if constexpr (MockTopicSession) {
            Runtime.GrabEdgeEvent<TEvMockPqEvents::TEvCreateSession>(PqGatewayNotifier, TDuration::Seconds(GrabTimeoutSec));
            MockReadSession = MockPqGateway->ExtractReadSession(TopicPath);
            MockReadSession->AddStartSessionEvent(42);
        }
    }

    NYql::NPq::NProto::TDqPqTopicSource BuildSource(
        bool emptyPredicate = false, const TString& consumer = DefaultPqConsumer, bool skipErrors = false) {
        NYql::NPq::NProto::TDqPqTopicSource settings;
        settings.SetEndpoint(GetDefaultPqEndpoint());
        settings.SetTopicPath(TopicPath);
        settings.SetConsumerName(consumer);
        settings.SetFormat("json_each_row");
        settings.MutableToken()->SetName("token");
        settings.SetDatabase(GetDefaultPqDatabase());
        settings.AddColumns("dt");
        settings.AddColumns("value");
        settings.AddColumnTypes("[DataType; Uint64]");
        settings.AddColumnTypes("[DataType; String]");
        if (!emptyPredicate) {
            settings.SetPredicate("TRUE");
        }
        settings.SetSkipJsonErrors(skipErrors);
        return settings;
    }

    void StopSession(NActors::TActorId readActorId, const NYql::NPq::NProto::TDqPqTopicSource& source) {
        auto event = std::make_unique<NFq::TEvRowDispatcher::TEvStopSession>();
        *event->Record.MutableSource() = source;
        Runtime.Send(new IEventHandle(TopicSession, readActorId, event.release()));
    }

    void ExpectMessageBatch(
        NActors::TActorId readActorId, TList<TRow> expected, bool expectNewDataArrived = true, std::vector<ui64> expectedLastOffset = {}) {
        while (!expected.empty()) {
            if (expectNewDataArrived) {
                ExpectNewDataArrived({ readActorId });
            }
            Runtime.Send(new IEventHandle(TopicSession, readActorId, new TEvRowDispatcher::TEvGetNextBatch()));
            auto eventHolder =
                Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvMessageBatch>(RowDispatcherActorId, TDuration::Seconds(GrabTimeoutSec));
            UNIT_ASSERT(eventHolder.Get() != nullptr);
            UNIT_ASSERT_VALUES_EQUAL(eventHolder->Get()->ReadActorId, readActorId);
            UNIT_ASSERT_VALUES_EQUAL(eventHolder->Cookie, ClientGenerations.at(readActorId));

            UNIT_ASSERT_VALUES_EQUAL(1, eventHolder->Get()->Record.MessagesSize());
            NFq::NRowDispatcherProto::TEvMessage message = eventHolder->Get()->Record.GetMessages(0);
            UNIT_ASSERT(message.OffsetsSize() <= expected.size());

            if (!expectedLastOffset.empty()) {
                UNIT_ASSERT_VALUES_EQUAL(expectedLastOffset.size(), message.OffsetsSize());
                for (size_t i = 0; i < message.OffsetsSize(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(expectedLastOffset[i], message.GetOffsets().Get(i));
                }
                expectedLastOffset.erase(expectedLastOffset.begin(), expectedLastOffset.begin() + message.OffsetsSize());
            }
            auto itEnd = expected.begin();
            advance(itEnd, message.OffsetsSize());
            TBatch expectedBatch{ expected.begin(), itEnd };
            expected.erase(expected.begin(), itEnd);
            CheckMessageBatch(eventHolder->Get()->GetPayload(message.GetPayloadId()), expectedBatch);
        }
    }

    void ExpectSessionError(NActors::TActorId readActorId, TStatusCode statusCode, TString message = "") {
        auto eventHolder = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvSessionError>(RowDispatcherActorId, TDuration::Seconds(GrabTimeoutSec));
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(eventHolder->Get()->ReadActorId, readActorId);
        UNIT_ASSERT_VALUES_EQUAL(eventHolder->Cookie, ClientGenerations.at(readActorId));

        const auto& record = eventHolder->Get()->Record;
        NYql::TIssues issues;
        NYql::IssuesFromMessage(record.GetIssues(), issues);
        NTests::CheckError(TStatus::Fail(record.GetStatusCode(), std::move(issues)), statusCode, message);
    }

    void ExpectNewDataArrived(TSet<NActors::TActorId> readActorIds) {
        size_t count = readActorIds.size();
        for (size_t i = 0; i < count; ++i) {
            auto eventHolder =
                Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvNewDataArrived>(RowDispatcherActorId, TDuration::Seconds(GrabTimeoutSec));
            UNIT_ASSERT(eventHolder.Get() != nullptr);
            UNIT_ASSERT(readActorIds.contains(eventHolder->Get()->ReadActorId));
            UNIT_ASSERT_VALUES_EQUAL(eventHolder->Cookie, ClientGenerations.at(eventHolder->Get()->ReadActorId));
            readActorIds.erase(eventHolder->Get()->ReadActorId);
        }
    }

    size_t ReadMessages(NActors::TActorId readActorId) {
        Runtime.Send(new IEventHandle(TopicSession, readActorId, new TEvRowDispatcher::TEvGetNextBatch()));
        auto eventHolder = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvMessageBatch>(RowDispatcherActorId, TDuration::Seconds(GrabTimeoutSec));
        UNIT_ASSERT(eventHolder.Get() != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(eventHolder->Get()->ReadActorId, readActorId);
        UNIT_ASSERT_VALUES_EQUAL(eventHolder->Cookie, ClientGenerations.at(readActorId));

        size_t numberMessages = 0;
        for (const auto& message : eventHolder->Get()->Record.GetMessages()) {
            numberMessages += message.OffsetsSize();
        }

        return numberMessages;
    }

    void ExpectStatistics(TMap<NActors::TActorId, TMaybe<ui64>> clients) {
        auto check = [&]() -> bool {
            auto eventHolder =
                Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvSessionStatistic>(RowDispatcherActorId, TDuration::Seconds(GrabTimeoutSec));
            UNIT_ASSERT(eventHolder.Get() != nullptr);
            if (clients.size() != eventHolder->Get()->Stat.Clients.size()) {
                return false;
            }
            for (const auto& client : eventHolder->Get()->Stat.Clients) {
                if (!clients.contains(client.ReadActorId)) {
                    return false;
                }
                UNIT_ASSERT_VALUES_EQUAL(client.Generation, ClientGenerations.at(client.ReadActorId));
                if (clients[client.ReadActorId] != client.Offset) {
                    return false;
                }
            }
            return true;
        };
        auto start = TInstant::Now();
        while (TInstant::Now() - start < TDuration::Seconds(5)) {
            if (check()) {
                return;
            }
        }
        UNIT_FAIL("ExpectStatistics timeout");
    }

    static TRow JsonMessage(ui64 index) {
        return TRow().AddUint64(100 * index).AddString(TStringBuilder() << "value" << index);
    }

    void PQWrite(const std::vector<TString>& sequence, ui64 firstMessageOffset = 0) {
        if constexpr (!MockTopicSession) {
            NYql::NDq::PQWrite(sequence, TopicPath, GetDefaultPqEndpoint());
        } else {
            ui64 offset = firstMessageOffset;
            TVector<IMockPqReadSession::TMessage> msgs;
            for (const auto& s : sequence) {
                msgs.push_back({ .Offset = offset++, .Data = s });
            }
            MockReadSession->AddDataReceivedEvent(msgs);
        }
    }

    void PassAway() {
        Runtime.Send(new IEventHandle(TopicSession, RowDispatcherActorId, new NActors::TEvents::TEvPoisonPill));
    }

public:
    const NKikimr::NMiniKQL::IFunctionRegistry::TPtr FunctionRegistry;
    IDqSchedulableWorkFactoryPtr WorkFactory;
    TString TopicPath;
    NActors::TActorId TopicSession;
    NActors::TActorId RowDispatcherActorId;
    NActors::TActorId CompileNotifier;
    NActors::TActorId PqGatewayNotifier;
    NYdb::TDriver Driver = NYdb::TDriver(NYdb::TDriverConfig().SetLog(std::unique_ptr<TLogBackend>(CreateLogBackend("cerr").Release())));
    std::shared_ptr<NYdb::ICredentialsProviderFactory> CredentialsProviderFactory;
    NActors::TActorId ReadActorId1;
    NActors::TActorId ReadActorId2;
    NActors::TActorId ReadActorId3;
    TMap<TActorId, ui64> ClientGenerations;
    ui32 PartitionId = 0;
    NConfig::TRowDispatcherConfig Config;
    NYql::NDq::IMemoryQuotaManager::TPtr MemoryQuotaManager;
    NMonitoring::TDynamicCounterPtr RowDispatcherCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TIntrusivePtr<IMockPqGateway> MockPqGateway;
    IMockPqReadSession::TPtr MockReadSession;

    const TString Json1 = "{\"dt\":100,\"value\":\"value1\"}";
    const TString Json2 = "{\"dt\":200,\"value\":\"value2\"}";
    const TString Json3 = "{\"dt\":300,\"value\":\"value3\"}";
    const TString Json4 = "{\"dt\":400,\"value\":\"value4\"}";
};

using TRealTopicFixture = TFixture<false>;
using TMockTopicFixture = TFixture<true>;

}   // anonymous namespace

Y_UNIT_TEST_SUITE(TopicSessionTests) {
    Y_UNIT_TEST_TWIN_F(SdkCallbacksWaitInOrder, SchedulerWakeup, TMockTopicFixture) {
        auto factory = std::make_shared<TTestCpuQuota>();
        WorkFactory = factory;
        const auto observer = Runtime.AllocateEdgeActor();
        factory->State->Observer = observer;
        factory->State->Delay = SchedulerWakeup ? TDuration::Seconds(1) : TDuration::MilliSeconds(20);
        Init("fake_topic");
        for (ui64 sequence : { 1, 2 }) {
            Runtime.Send(new IEventHandle(
                TopicSession, observer, new NMessageStream::TEvExecuteMessageStreamCallback([state = factory->State, observer, sequence] {
                    UNIT_ASSERT(state->Executing);
                    TActivationContext::Send(new IEventHandle(observer, {}, new NActors::TEvents::TEvPong(), 0, sequence));
                })));
        }
        UNIT_ASSERT(Runtime.GrabEdgeEvent<NActors::TEvents::TEvPing>(observer, WAIT_TIMEOUT));
        factory->State->Allow = true;
        if constexpr (SchedulerWakeup) {
            Runtime.Send(new IEventHandle(TopicSession, observer, NKqp::NScheduler::TSchedulableTask::GetResumeEvent().release()));
        }
        for (ui64 sequence : { 1, 2 }) {
            auto done = Runtime.GrabEdgeEvent<NActors::TEvents::TEvPong>(observer, WAIT_TIMEOUT);
            UNIT_ASSERT(done);
            UNIT_ASSERT_VALUES_EQUAL(done->Cookie, sequence);
        }
        if constexpr (SchedulerWakeup) {
            // Run a final callback after the original retry deadline. Only that
            // callback may acquire quota once the queue has drained.
            const auto attempts = factory->State->Attempts.load();
            Runtime.GetActorSystem(0)->Schedule(factory->State->Delay + TDuration::MilliSeconds(50),
                new IEventHandle(TopicSession, observer, new NMessageStream::TEvExecuteMessageStreamCallback([observer] {
                    TActivationContext::Send(observer, std::make_unique<NActors::TEvents::TEvPong>());
                })));
            UNIT_ASSERT(Runtime.GrabEdgeEvent<NActors::TEvents::TEvPong>(observer, WAIT_TIMEOUT));
            UNIT_ASSERT_VALUES_EQUAL(factory->State->Attempts.load(), attempts + 1);
        }
        PassAway();
    }

    Y_UNIT_TEST_F(TopicReadWaitsForCpuQuota, TMockTopicFixture) {
        auto factory = std::make_shared<TTestCpuQuota>();
        WorkFactory = factory;
        const auto observer = Runtime.AllocateEdgeActor();
        factory->State->Observer = observer;
        Init("fake_topic");
        StartSession(ReadActorId1, BuildSource(true));
        PQWrite({ R"({"dt":100,"value":"value1"})" }, 42);
        UNIT_ASSERT(Runtime.GrabEdgeEvent<NActors::TEvents::TEvPing>(observer, WAIT_TIMEOUT));
        UNIT_ASSERT_VALUES_EQUAL(MockReadSession->GetInflightEventsCount(), 2);
        // The first queued read consumes the partition start event. The SDK callback
        // must run before the next read takes the data batch.
        Runtime.Send(new IEventHandle(TopicSession, observer,
            new NMessageStream::TEvExecuteMessageStreamCallback([session = MockReadSession, state = factory->State, observer] {
                UNIT_ASSERT(state->Executing);
                UNIT_ASSERT_VALUES_EQUAL(session->GetInflightEventsCount(), 1);
                TActivationContext::Send(observer, std::make_unique<NActors::TEvents::TEvPong>());
            })));
        factory->State->Allow = true;
        Runtime.Send(new IEventHandle(TopicSession, observer, NKqp::NScheduler::TSchedulableTask::GetResumeEvent().release()));
        UNIT_ASSERT(Runtime.GrabEdgeEvent<NActors::TEvents::TEvPong>(observer, WAIT_TIMEOUT));
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) });
        PassAway();
    }

    Y_UNIT_TEST_F(TimedJsonBatchWaitsForCpuQuota, TMockTopicFixture) {
        auto factory = std::make_shared<TTestCpuQuota>();
        WorkFactory = factory;
        const auto observer = RowDispatcherActorId;
        factory->State->Observer = observer;
        factory->State->Allow = true;
        Init("timed_json", std::numeric_limits<ui64>::max(), 0, {}, 1000);
        StartSession(ReadActorId1, BuildSource(true));
        PQWrite({ Json1 }, 42);
        NTests::WaitFor(WAIT_TIMEOUT, "SDK batch consumed", [&] {
            return MockReadSession->GetInflightEventsCount() == 0;
        });

        factory->State->Allow = false;
        // A positive deadline event also wakes the real-thread runtime when no data arrives.
        Runtime.GetActorSystem(0)->Schedule(TDuration::Seconds(3), new IEventHandle(observer, {}, new NActors::TEvents::TEvPong()));
        TAutoPtr<IEventHandle> handle;
        const auto [deadline, arrived] =
            Runtime.GrabEdgeEvents<NActors::TEvents::TEvPong, TEvRowDispatcher::TEvNewDataArrived>(handle, WAIT_TIMEOUT);
        UNIT_ASSERT(deadline && !arrived);
        UNIT_ASSERT(Runtime.GrabEdgeEvent<NActors::TEvents::TEvPing>(observer, WAIT_TIMEOUT));
        factory->State->Allow = true;
        Runtime.Send(new IEventHandle(TopicSession, observer, NKqp::NScheduler::TSchedulableTask::GetResumeEvent().release()));
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) }, true, { 42 });
        PassAway();
    }

    Y_UNIT_TEST(FatalErrorWithLateCompileResponse) {
        NActors::TTestActorRuntime runtime;
        TAutoPtr<TAppPrepare> app = new TAppPrepare();
        runtime.Initialize(app->Unwrap());
        const auto registry = NKikimr::NMiniKQL::CreateFunctionRegistry(&PrintBackTrace, NKikimr::NMiniKQL::CreateBuiltinRegistry(), false, {});
        const auto dispatcher = runtime.AllocateEdgeActor();
        const auto compiler = runtime.AllocateEdgeActor();
        const auto notifier = runtime.AllocateEdgeActor();
        const auto reader1 = runtime.AllocateEdgeActor();
        const auto reader2 = runtime.AllocateEdgeActor();
        const auto gateway = CreateMockPqGateway({ .Runtime = &runtime, .Notifier = notifier });
        NConfig::TRowDispatcherConfig config;
        config.SetTimeoutBeforeStartSessionSec(0);
        NYdb::TDriver driver(NYdb::TDriverConfig{});
        const auto topic = runtime.Register(
            NewTopicSession("read_group", "topic", "endpoint", "database", config, registry.Get(), dispatcher, compiler, 0, driver, {},
                MakeIntrusive<NMonitoring::TDynamicCounters>(), MakeIntrusive<NMonitoring::TDynamicCounters>(), gateway, 16000000, false)
                .release());
        runtime.EnableScheduleForActor(topic);

        NYql::NPq::NProto::TDqPqTopicSource source;
        source.SetTopicPath("topic");
        source.SetConsumerName("consumer");
        source.SetFormat("raw");
        source.AddColumns("data");
        source.AddColumnTypes("[DataType; String]");
        runtime.SendAsync(new IEventHandle(topic, reader1, new TEvRowDispatcher::TEvStartSession(source, { 0 }, "", {}, 0, "query1")));
        runtime.GrabEdgeEvent<TEvMockPqEvents::TEvCreateSession>(notifier);
        const auto readSession = gateway->ExtractReadSession("topic");
        UNIT_ASSERT(readSession);
        readSession->AddStartSessionEvent();

        source.SetPredicate("TRUE");
        runtime.SendAsync(new IEventHandle(topic, reader2, new TEvRowDispatcher::TEvStartSession(source, { 0 }, "", {}, 0, "query2")));
        const auto request = runtime.GrabEdgeEvent<TEvRowDispatcher::TEvPurecalcCompileRequest>(compiler);
        const auto formatHandler = request->Sender;
        bool shutdownQueued = false;
        bool lateResponseDelivered = false;
        auto oldFilter = runtime.SetEventFilter([&](auto&, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvRowDispatcher::TEvSessionError::EventType) {
                UNIT_ASSERT_C(runtime.FindActor(topic), "Client callback used a destroyed topic session");
                if (event->Get<TEvRowDispatcher::TEvSessionError>()->IsFatalError && !shutdownQueued) {
                    shutdownQueued = true;
                    // The dispatcher and compiler can enqueue these while FatalError is still running.
                    runtime.SendAsync(new IEventHandle(topic, dispatcher, new NActors::TEvents::TEvPoisonPill()));
                    runtime.SendAsync(IEventHandle::Create(formatHandler, compiler,
                        NActors::NewEvent<TEvRowDispatcher::TEvPurecalcCompileResponse>(EStatusId::INTERNAL_ERROR, NYql::TIssues{}), 0,
                        request->Cookie));
                }
            }
            return false;
        });
        auto oldObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->Recipient == formatHandler && event->GetTypeRewrite() == TEvRowDispatcher::TEvPurecalcCompileResponse::EventType) {
                UNIT_ASSERT(!runtime.FindActor(topic));
                lateResponseDelivered = true;
            }
            return NActors::TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER {
            runtime.SetEventFilter(std::move(oldFilter));
            runtime.SetObserverFunc(std::move(oldObserver));
        };
        readSession->AddCloseSessionEvent(NYdb::EStatus::UNAVAILABLE);
        TDispatchOptions options;
        options.FinalEvents.emplace_back([&](IEventHandle& event) {
            return event.Recipient == formatHandler && event.GetTypeRewrite() == NActors::TEvents::TEvPoison::EventType;
        });
        runtime.DispatchEvents(options);
        UNIT_ASSERT(shutdownQueued);
        UNIT_ASSERT(lateResponseDelivered);
        UNIT_ASSERT(!runtime.FindActor(topic));
        UNIT_ASSERT(!runtime.FindActor(formatHandler));
    }

    Y_UNIT_TEST_F(MemoryQuotaLimitsSdkReadBuffer, TRealTopicFixture) {
        auto manager = std::make_shared<NYql::NDq::TGuaranteeQuotaManager>(8_MB, 8_MB);
        MemoryQuotaManager = manager;
        Init("topic1");
        StartSession(ReadActorId1, BuildSource(true));
        ExpectSessionError(ReadActorId1, EStatusId::OVERLOADED, "Row dispatcher memory limit exceeded");
        StartSession(ReadActorId2, BuildSource(true), Nothing(), true);
        ExpectSessionError(ReadActorId2, EStatusId::OVERLOADED, "Row dispatcher memory limit exceeded");
    }

    Y_UNIT_TEST_TWIN_F(BoundedBatchesRetainQuotaAndPreserveOffsets, WithMemoryManager, TMockTopicFixture) {
        auto manager = std::make_shared<TCountingQuotaManager>(128_MB, 128_MB);
        if constexpr (WithMemoryManager) {
            MemoryQuotaManager = manager;
        }
        Init("fake_topic", 1);
        auto source = BuildSource(true);
        source.SetFormat("raw");
        source.ClearColumns();
        source.ClearColumnTypes();
        source.AddColumns("data");
        source.AddColumnTypes("[DataType; String]");
        StartSession(ReadActorId1, source);

        const TString large(MAX_BATCH_SIZE + 1, 'x');
        PQWrite({ large, large, "last" }, 42);
        auto readBatch = [&](ui64 offset, const TString& data) {
            ExpectNewDataArrived({ ReadActorId1 });
            Runtime.Send(new IEventHandle(TopicSession, ReadActorId1, new TEvRowDispatcher::TEvGetNextBatch()));
            auto event = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvMessageBatch>(RowDispatcherActorId, WAIT_TIMEOUT);
            UNIT_ASSERT(event);
            const auto& record = event->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.MessagesSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(record.GetNextMessageOffset(), offset + 1);
            const auto& message = record.GetMessages(0);
            UNIT_ASSERT_VALUES_EQUAL(message.OffsetsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(message.GetOffsets(0), offset);
            CheckMessageBatch(event->Get()->GetPayload(message.GetPayloadId()), TBatch().AddRow(TRow().AddString(data)));
        };
        readBatch(42, large);
        ExpectStatistics({ { ReadActorId1, 43 } });
        readBatch(43, large);
        readBatch(44, "last");
        ExpectStatistics({ { ReadActorId1, 45 } });

        const auto requests = manager->Requests.load();
        const auto releases = manager->Releases.load();
        const auto retainedQuota = manager->GetCurrentQuota();
        for (ui64 offset = 45; offset < 55; ++offset) {
            PQWrite({ "small" }, offset);
            readBatch(offset, "small");
        }
        UNIT_ASSERT_VALUES_EQUAL(manager->Requests.load(), requests);
        UNIT_ASSERT_VALUES_EQUAL(manager->Releases.load(), releases);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), retainedQuota);
        const auto memoryCounters =
            RowDispatcherCounters->GetSubgroup("topic", "fake_topic")->GetSubgroup("read_group", "read_group")->FindSubgroup("component",
                "MemoryQuota");
        UNIT_ASSERT(memoryCounters);
        TVector<NMonitoring::TDynamicCounters::TCounterPtr> sensors;
        ui64 reportedQuota = 0;
        for (const auto* name :
            { "ReadSessionMemory", "InFlightMemory", "PackingMemory", "ClientDataMemory", "FormatHandlerAlloc", "RawParserAlloc" }) {
            const auto sensor = memoryCounters->FindCounter(name);
            UNIT_ASSERT_C(sensor, name);
            UNIT_ASSERT_GT(sensor->Val(), 0);
            reportedQuota += sensor->Val();
            sensors.push_back(sensor);
        }
        if constexpr (WithMemoryManager) {
            UNIT_ASSERT_VALUES_EQUAL(reportedQuota, retainedQuota);
        } else {
            UNIT_ASSERT_GT(reportedQuota, 0);
            UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
        }
        UNIT_ASSERT(!memoryCounters->FindCounter("JsonParserAlloc"));
        PassAway();
        NTests::WaitFor(WAIT_TIMEOUT, "topic session quota release", [&] {
            for (const auto& sensor : sensors) {
                if (sensor->Val()) {
                    return false;
                }
            }
            return manager->GetCurrentQuota() == 0;
        });
    }

    Y_UNIT_TEST_TWIN_F(MemoryQuotaSensorsCoverJsonAndFilter, WithMemoryManager, TMockTopicFixture) {
        auto manager = std::make_shared<TCountingQuotaManager>(128_MB, 128_MB);
        if constexpr (WithMemoryManager) {
            MemoryQuotaManager = manager;
        }
        Init("fake_topic");
        auto source = BuildSource();
        auto* taskSensor = source.AddTaskSensorLabel();
        taskSensor->SetLabel("query_name");
        taskSensor->SetValue("memory_sensor_test");
        StartSession(ReadActorId1, source);
        PQWrite({ Json1 }, 42);
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) });
        ExpectStatistics({ { ReadActorId1, 43 } });

        const auto sessionMemoryCounters =
            RowDispatcherCounters->GetSubgroup("topic", "fake_topic")->GetSubgroup("read_group", "read_group")->FindSubgroup("component",
                "MemoryQuota");
        UNIT_ASSERT(sessionMemoryCounters);
        const auto readSessionSensor = sessionMemoryCounters->FindCounter("ReadSessionMemory");
        UNIT_ASSERT(readSessionSensor);
        UNIT_ASSERT_GT(readSessionSensor->Val(), 0);
        const auto memoryCounters = RowDispatcherCounters->GetSubgroup("query_name", "memory_sensor_test")
                                        ->GetSubgroup("topic", "fake_topic")
                                        ->GetSubgroup("read_group", "read_group")
                                        ->FindSubgroup("component", "MemoryQuota");
        UNIT_ASSERT(memoryCounters);
        TVector<NMonitoring::TDynamicCounters::TCounterPtr> sensors{ readSessionSensor };
        ui64 reportedQuota = readSessionSensor->Val();
        for (const auto* name : { "InFlightMemory", "PackingMemory", "ClientDataMemory", "FormatHandlerAlloc", "JsonParserAlloc",
                 "ColumnIndexMemory", "SimdJsonMemory", "FilterAlloc" }) {
            const auto sensor = memoryCounters->FindCounter(name);
            UNIT_ASSERT_C(sensor, name);
            UNIT_ASSERT_GT(sensor->Val(), 0);
            reportedQuota += sensor->Val();
            sensors.push_back(sensor);
        }
        if constexpr (WithMemoryManager) {
            UNIT_ASSERT_VALUES_EQUAL(reportedQuota, manager->GetCurrentQuota());
        } else {
            UNIT_ASSERT_GT(reportedQuota, 0);
            UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
        }
        UNIT_ASSERT(!memoryCounters->FindCounter("RawParserAlloc"));
        UNIT_ASSERT(!RowDispatcherCounters->FindSubgroup("component", "MemoryQuota"));

        PassAway();
        NTests::WaitFor(WAIT_TIMEOUT, "memory quota sensors released", [&] {
            for (const auto& sensor : sensors) {
                if (sensor->Val()) {
                    return false;
                }
            }
            return manager->GetCurrentQuota() == 0;
        });
    }

    Y_UNIT_TEST_F(InflightQuotaFailurePrecedesSending, TMockTopicFixture) {
        constexpr ui64 limit = 128_MB;
        auto manager = std::make_shared<TCountingQuotaManager>(limit, limit);
        MemoryQuotaManager = manager;
        Init("fake_topic");
        auto source = BuildSource(true);
        source.SetFormat("raw");
        source.ClearColumns();
        source.ClearColumnTypes();
        source.AddColumns("data");
        source.AddColumnTypes("[DataType; String]");
        StartSession(ReadActorId1, source);
        const auto baseline = manager->GetCurrentQuota();
        PQWrite({ TString(MAX_BATCH_SIZE + 1, 'x') });
        // The large row finishes packing before the read actor requests it.
        NTests::WaitFor(WAIT_TIMEOUT, "input, packer and completed batch reservations", [&] {
            return manager->GetCurrentQuota() >= baseline + 3 * MAX_BATCH_SIZE;
        });
        {
            TMemoryQuota competingBuffer(manager);
            competingBuffer.Resize(limit - manager->GetCurrentQuota());
            ExpectNewDataArrived({ ReadActorId1 });
            Runtime.Send(new IEventHandle(TopicSession, ReadActorId1, new TEvRowDispatcher::TEvGetNextBatch()));
            TAutoPtr<IEventHandle> handle;
            auto [batch, error] =
                Runtime.GrabEdgeEvents<TEvRowDispatcher::TEvMessageBatch, TEvRowDispatcher::TEvSessionError>(handle, WAIT_TIMEOUT);
            UNIT_ASSERT(!batch);
            UNIT_ASSERT(error);
            UNIT_ASSERT(error->Record.GetStatusCode() == EStatusId::OVERLOADED);
            NYql::TIssues issues;
            NYql::IssuesFromMessage(error->Record.GetIssues(), issues);
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "bytes for InFlightMemory");
        }
        PassAway();
        NTests::WaitFor(WAIT_TIMEOUT, "topic session quota release", [&] {
            return manager->GetCurrentQuota() == 0;
        });
    }

    Y_UNIT_TEST_F(BoundedBatchesPreserveTrailingWatermark, TMockTopicFixture) {
        Init("fake_topic");
        auto source = BuildSource();
        source.SetPredicate("value != 'skip'");
        source.SetWatermarkExpr("CAST(dt AS Timestamp?)");
        StartSession(ReadActorId1, source);
        const TString large(MAX_BATCH_SIZE + 1, 'x');
        PQWrite({ TStringBuilder() << R"({"dt":100,"value":")" << large << R"("})", R"({"dt":200,"value":"skip"})" }, 42);
        // Wait until both rows, including the filtered one, have been parsed.
        NTests::WaitFor(WAIT_TIMEOUT, "trailing watermark parsed", [&] {
            auto stat = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvSessionStatistic>(RowDispatcherActorId, WAIT_TIMEOUT);
            return stat && stat->Get()->Stat.Clients.size() == 1 && stat->Get()->Stat.Clients.front().ReadLagMessages == 0;
        });
        for (ui64 offset = 42; offset <= 43; ++offset) {
            ExpectNewDataArrived({ ReadActorId1 });
            Runtime.Send(new IEventHandle(TopicSession, ReadActorId1, new TEvRowDispatcher::TEvGetNextBatch()));
            auto event = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvMessageBatch>(RowDispatcherActorId, WAIT_TIMEOUT);
            UNIT_ASSERT(event);
            const auto& record = event->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetNextMessageOffset(), offset + 1);
            UNIT_ASSERT_VALUES_EQUAL(record.MessagesSize(), 1);
            const auto& message = record.GetMessages(0);
            UNIT_ASSERT_VALUES_EQUAL(message.OffsetsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(message.GetOffsets(0), offset);
            UNIT_ASSERT_VALUES_EQUAL(message.WatermarksUsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(message.GetWatermarksUs(0), (offset - 41) * 100);
            if (offset == 42) {
                CheckMessageBatch(event->Get()->GetPayload(message.GetPayloadId()), TBatch().AddRow(TRow().AddUint64(100).AddString(large)));
            }
        }
        PassAway();
    }

    Y_UNIT_TEST_F(WatermarkOnlyBatchKeepsProcessedOffsetUntilSent, TMockTopicFixture) {
        Init("fake_topic");
        auto source = BuildSource();
        source.SetPredicate("FALSE");
        source.SetWatermarkExpr("CAST(dt AS Timestamp?)");
        StartSession(ReadActorId1, source);
        PQWrite({ Json1 }, 42);
        ExpectNewDataArrived({ ReadActorId1 });

        NTests::WaitFor(WAIT_TIMEOUT, "watermark-only row parsed", [&] {
            auto stat = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvSessionStatistic>(RowDispatcherActorId, WAIT_TIMEOUT);
            if (!stat || stat->Get()->Stat.Clients.size() != 1) {
                return false;
            }
            const auto& client = stat->Get()->Stat.Clients.front();
            if (!client.ReadBytes || client.ReadLagMessages) {
                return false;
            }
            UNIT_ASSERT(!client.Offset);
            return true;
        });

        Runtime.Send(new IEventHandle(TopicSession, ReadActorId1, new TEvRowDispatcher::TEvGetNextBatch()));
        auto event = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvMessageBatch>(RowDispatcherActorId, WAIT_TIMEOUT);
        UNIT_ASSERT(event);
        const auto& record = event->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetNextMessageOffset(), 43);
        UNIT_ASSERT_VALUES_EQUAL(record.MessagesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetMessages(0).WatermarksUsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetMessages(0).GetWatermarksUs(0), 100);
        ExpectStatistics({ { ReadActorId1, 43 } });
        PassAway();
    }

    Y_UNIT_TEST_F(TwoSessionsWithoutOffsets, TRealTopicFixture) {
        const TString topicName = "topic1";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource();
        StartSession(ReadActorId1, source);
        ExpectStatistics({ { ReadActorId1, Nothing() } });
        StartSession(ReadActorId2, source);
        ExpectStatistics({ { ReadActorId1, Nothing() }, { ReadActorId2, Nothing() } });

        std::vector<TString> data = { Json1 };
        PQWrite(data);
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });

        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(1) }, false);
        ExpectStatistics({ { ReadActorId1, 1 }, { ReadActorId2, 1 } });

        data = { Json2 };
        PQWrite(data);
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });

        ExpectStatistics({ { ReadActorId1, 1 }, { ReadActorId2, 1 } });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(2) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(2) }, false);
        ExpectStatistics({ { ReadActorId1, 2 }, { ReadActorId2, 2 } });

        auto source2 = BuildSource(false, "OtherConsumer");
        StartSession(ReadActorId3, source2, Nothing(), true);
        ExpectSessionError(ReadActorId3, EStatusId::PRECONDITION_FAILED, "Use the same consumer");

        StopSession(ReadActorId1, source);
        StopSession(ReadActorId2, source);
    }

    Y_UNIT_TEST_F(TwoSessionWithoutPredicate, TRealTopicFixture) {
        const TString topicName = "twowithoutpredicate";
        PQCreateStream(topicName);
        Init(topicName);
        auto source1 = BuildSource(true);
        auto source2 = BuildSource(true);
        StartSession(ReadActorId1, source1);
        StartSession(ReadActorId2, source2);

        const std::vector<TString> data = { Json1 };
        PQWrite(data);
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(1) }, false);

        StopSession(ReadActorId1, source1);
        StopSession(ReadActorId2, source2);
    }

    Y_UNIT_TEST_F(SessionWithPredicateAndSessionWithoutPredicate, TRealTopicFixture) {
        const TString topicName = "topic2";
        PQCreateStream(topicName);
        Init(topicName);
        auto source1 = BuildSource(false);
        auto source2 = BuildSource(true);
        StartSession(ReadActorId1, source1);
        StartSession(ReadActorId2, source2);

        const std::vector<TString> data = { Json1 };
        PQWrite(data);
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(1) }, false);

        StopSession(ReadActorId1, source1);
        StopSession(ReadActorId2, source2);
    }

    Y_UNIT_TEST_F(SecondSessionWithoutOffsetsAfterSessionConnected, TRealTopicFixture) {
        const TString topicName = "topic3";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource();
        StartSession(ReadActorId1, source);

        const std::vector<TString> data = { Json1 };
        PQWrite(data);
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) });

        StartSession(ReadActorId2, source);

        const std::vector<TString> data2 = { Json2 };
        PQWrite(data2);
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });

        ExpectMessageBatch(ReadActorId1, { JsonMessage(2) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(2) }, false);

        StopSession(ReadActorId1, source);
        StopSession(ReadActorId2, source);
    }

    Y_UNIT_TEST_TWIN_F(ReadOffsetBeforeCommittedFails, ZeroOffset, TRealTopicFixture) {
        const TString topicName = TStringBuilder() << "ReadOffsetBeforeCommittedFails" << ZeroOffset;
        PQCreateStream(topicName);
        Init(topicName);
        PQWrite({ Json1, Json2, Json3 });
        NYdb::NTopic::TTopicClient client(
            Driver, NYdb::NTopic::TTopicClientSettings().Database(GetDefaultPqDatabase()).DiscoveryEndpoint(GetDefaultPqEndpoint()));
        const auto commit = client.CommitOffset(topicName, 0, DefaultPqConsumer, 3).GetValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());

        const ui64 readOffset = ZeroOffset ? 0 : 1;
        StartSession(ReadActorId1, BuildSource(true), readOffset);
        ExpectSessionError(ReadActorId1, EStatusId::BAD_REQUEST,
            TStringBuilder() << "trying to read from position that is less than committed: read " << readOffset << " committed 3");

        const auto describe =
            client.DescribeConsumer(topicName, DefaultPqConsumer, NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        const auto& partitions = describe.GetConsumerDescription().GetPartitions();
        UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
        UNIT_ASSERT(partitions.front().GetPartitionConsumerStats());
        UNIT_ASSERT_VALUES_EQUAL(partitions.front().GetPartitionConsumerStats()->GetCommittedOffset(), 3);
    }

    Y_UNIT_TEST_F(TwoSessionsWithOffsets, TRealTopicFixture) {
        const TString topicName = "topic4";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource();
        const std::vector<TString> data = { Json1, Json2, Json3 };
        PQWrite(data);

        StartSession(ReadActorId1, source, 1);
        StartSession(ReadActorId2, source, 2);

        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(2), JsonMessage(3) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(3) }, false);

        const std::vector<TString> data2 = { Json4 };
        PQWrite(data2);
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(4) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(4) }, false);

        StopSession(ReadActorId1, source);
        StopSession(ReadActorId2, source);
    }

    Y_UNIT_TEST_F(BadDataSessionError, TRealTopicFixture) {
        const TString topicName = "topic5";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource();
        StartSession(ReadActorId1, source);

        const std::vector<TString> data = { "not json", "noch einmal / nicht json" };
        PQWrite(data);

        ExpectSessionError(ReadActorId1, EStatusId::BAD_REQUEST, "INCORRECT_TYPE: The JSON element does not have the requested type.");
        StopSession(ReadActorId1, source);
    }

    Y_UNIT_TEST_F(WrongFieldType, TRealTopicFixture) {
        const TString topicName = "wrong_field";
        PQCreateStream(topicName);
        Init(topicName);

        auto source = BuildSource();
        StartSession(ReadActorId1, source);

        source.AddColumns("field1");
        source.AddColumnTypes("[DataType; String]");
        StartSession(ReadActorId2, source);

        PQWrite({ Json1 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1) });
        ExpectSessionError(ReadActorId2, EStatusId::PRECONDITION_FAILED, "Failed to parse json messages, found 1 missing values");

        PQWrite({ Json2 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(2) });
        ExpectSessionError(ReadActorId2, EStatusId::PRECONDITION_FAILED, "Failed to parse json messages, found 1 missing values");

        StopSession(ReadActorId1, source);
        StopSession(ReadActorId2, source);
    }

    Y_UNIT_TEST_F(RestartForDifferentFormatFlushesBufferedJson, TMockTopicFixture) {
        // Keep the JSON batch buffered until the new raw client restarts the SDK session.
        Init("mixed_formats", std::numeric_limits<ui64>::max(), 0, {}, 60000);
        auto jsonSource = BuildSource(true);
        StartSession(ReadActorId1, jsonSource);
        PQWrite({ Json1, Json2, Json3 });
        NTests::WaitFor(WAIT_TIMEOUT, "JSON input buffered", [&] {
            auto event = Runtime.GrabEdgeEvent<TEvRowDispatcher::TEvSessionStatistic>(RowDispatcherActorId, WAIT_TIMEOUT);
            return event && event->Get()->Stat.Common.LastReadedOffset == 2;
        });

        auto rawSource = BuildSource(true);
        rawSource.SetFormat("raw");
        rawSource.ClearColumns();
        rawSource.ClearColumnTypes();
        rawSource.AddColumns("data");
        rawSource.AddColumnTypes("[DataType; String]");
        StartSession(ReadActorId2, rawSource, 1, false, 23);

        // Restart must flush the other format before historical messages are replayed.
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1), JsonMessage(2), JsonMessage(3) }, true, { 0, 1, 2 });
        PQWrite({ Json2, Json3 }, 1);
        ExpectMessageBatch(ReadActorId2, { TRow().AddString(Json2), TRow().AddString(Json3) }, true, { 1, 2 });
        ExpectStatistics({ { ReadActorId1, 3 }, { ReadActorId2, 3 } });
        PassAway();
    }

    Y_UNIT_TEST_F(RestartSessionIfNewClientWithOffset, TRealTopicFixture) {
        const TString topicName = "topic6";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource();
        StartSession(ReadActorId1, source);

        const std::vector<TString> data = { Json1, Json2, Json3 };   // offset 0, 1, 2
        PQWrite(data);
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1), JsonMessage(2), JsonMessage(3) });

        // Restart topic session.
        StartSession(ReadActorId2, source, 1);
        ExpectNewDataArrived({ ReadActorId2 });

        PQWrite({ Json4 });
        ExpectNewDataArrived({ ReadActorId1 });

        ExpectMessageBatch(ReadActorId1, { JsonMessage(4) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(2), JsonMessage(3), JsonMessage(4) }, false);

        StopSession(ReadActorId1, source);
        StopSession(ReadActorId2, source);
    }

    Y_UNIT_TEST_F(RestartSessionIfNewClientWithOffsetConfirmStartRace, TRealTopicFixture) {
        const TString topicName = "topic6001";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource();

        PQWrite({ Json1, Json2, Json3 });   // offset 0, 1, 2
        StartSession(ReadActorId1, source, 3);
        ExpectStatistics({ { ReadActorId1, Nothing() } });
        // We should better wait till Confirm; sadly, on unpatched rd confirm changes nothing visible (no new event is sent, statistics is not changed); so, just try to wait it out (test is safe - "unlucky" case (could've been) false positive: local runs with fix reverted shows that 3s delay is unsufficient, and 5s is sufficient)
        Sleep(TDuration::Seconds(10));

        // Restart topic session.
        StartSession(ReadActorId2, source, 1);
        ExpectNewDataArrived({ ReadActorId2 });

        PQWrite({ Json4 });   // offset 3
        ExpectNewDataArrived({ ReadActorId1 });

        ExpectMessageBatch(ReadActorId1, { JsonMessage(4) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(2), JsonMessage(3), JsonMessage(4) }, false);

        StopSession(ReadActorId1, source);
        StopSession(ReadActorId2, source);
    }

    Y_UNIT_TEST_F(ReadNonExistentTopic, TRealTopicFixture) {
        const TString topicName = "topic7";
        Init(topicName);
        auto source = BuildSource();
        StartSession(ReadActorId1, source);
        ExpectSessionError(ReadActorId1, EStatusId::SCHEME_ERROR, "no path");
        StopSession(ReadActorId1, source);
    }

    Y_UNIT_TEST_F(SlowSession, TRealTopicFixture) {
        const TString topicName = "topic8";
        PQCreateStream(topicName);
        Init(topicName, 40);
        auto source = BuildSource();
        StartSession(ReadActorId1, source);
        StartSession(ReadActorId2, source);   // slow session

        size_t messagesSize = 5;
        auto writeMessages = [&]() {
            for (size_t i = 0; i < messagesSize; ++i) {
                const std::vector<TString> data = { Json1 };
                PQWrite(data);
            }
            Sleep(TDuration::MilliSeconds(100));
        };

        writeMessages();
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });

        auto readMessages = ReadMessages(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(readMessages, messagesSize);

        // Reading from yds is stopped.
        writeMessages();

        readMessages = ReadMessages(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(readMessages, 0);
        readMessages = ReadMessages(ReadActorId2);
        UNIT_ASSERT_VALUES_EQUAL(readMessages, messagesSize);

        Sleep(TDuration::MilliSeconds(100));

        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });
        readMessages = ReadMessages(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(readMessages, messagesSize);

        writeMessages();
        StopSession(ReadActorId2, source);   // delete slow client, clear unread buffer
        Sleep(TDuration::MilliSeconds(200));   // > 100 (BatchCreationTimeoutMs)

        readMessages = ReadMessages(ReadActorId1);
        UNIT_ASSERT_VALUES_EQUAL(readMessages, messagesSize);
        StopSession(ReadActorId1, source);
    }

    Y_UNIT_TEST_F(TwoSessionsWithDifferentSchemes, TRealTopicFixture) {
        const TString topicName = "dif_schemes";
        PQCreateStream(topicName);
        Init(topicName);
        auto source1 = BuildSource();
        auto source2 = BuildSource();
        source2.AddColumns("field1");
        source2.AddColumnTypes("[DataType; String]");

        StartSession(ReadActorId1, source1);
        StartSession(ReadActorId2, source2);

        TString json1 = "{\"dt\":100,\"value\":\"value1\", \"field1\":\"field1\"}";
        TString json2 = "{\"dt\":200,\"value\":\"value2\", \"field1\":\"field2\"}";

        PQWrite({ json1, json2 });
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1), JsonMessage(2) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(1).AddString("field1"), JsonMessage(2).AddString("field2") }, false);

        auto source3 = BuildSource();
        source3.AddColumns("field2");
        source3.AddColumnTypes("[DataType; String]");
        auto readActorId3 = Runtime.AllocateEdgeActor();
        StartSession(readActorId3, source3);

        TString json3 = "{\"dt\":300,\"value\":\"value3\", \"field1\":\"value1_field1\", \"field2\":\"value1_field2\"}";
        PQWrite({ json3 });
        ExpectNewDataArrived({ ReadActorId1, ReadActorId2, readActorId3 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(3) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(3).AddString("value1_field1") }, false);
        ExpectMessageBatch(readActorId3, { JsonMessage(3).AddString("value1_field2") }, false);

        StopSession(ReadActorId1, source3);
        StopSession(readActorId3, source3);

        TString json4 = "{\"dt\":400,\"value\":\"value4\", \"field1\":\"value2_field1\", \"field2\":\"value2_field2\"}";
        TString json5 = "{\"dt\":500,\"value\":\"value5\", \"field1\":\"value3_field1\", \"field2\":\"value3_field2\"}";
        PQWrite({ json4, json5 });
        ExpectMessageBatch(ReadActorId2, { JsonMessage(4).AddString("value2_field1"), JsonMessage(5).AddString("value3_field1") });

        StopSession(ReadActorId1, source1);
        StopSession(ReadActorId2, source2);
    }

    Y_UNIT_TEST_F(TwoSessionsWithDifferentColumnTypes, TRealTopicFixture) {
        const TString topicName = "dif_types";
        PQCreateStream(topicName);
        Init(topicName);

        auto source1 = BuildSource();
        source1.AddColumns("field1");
        source1.AddColumnTypes("[OptionalType; [DataType; String]]");
        StartSession(ReadActorId1, source1);

        TString json1 = "{\"dt\":100,\"field1\":\"str\",\"value\":\"value1\"}";
        PQWrite({ json1 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1).AddString("str", true) });

        auto source2 = BuildSource();
        source2.AddColumns("field1");
        source2.AddColumnTypes("[DataType; String]");
        StartSession(ReadActorId2, source2, Nothing(), true);
        ExpectSessionError(ReadActorId2, EStatusId::SCHEME_ERROR,
            "Use the same column type in all queries via RD, current type for column `field1` is [OptionalType; [DataType; String]] (requested "
            "type is [DataType; String])");
    }

    Y_UNIT_TEST_F(RestartSessionIfQueryStopped, TMockTopicFixture) {
        Init("fake_topic", 1000);
        auto source = BuildSource();

        StartSession(ReadActorId1, source);
        std::vector<TString> data = { Json1, Json2, Json3 };
        PQWrite(data, 1);
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1), JsonMessage(2), JsonMessage(3) });

        StartSession(ReadActorId2, source, 1);
        std::vector<TString> data2 = { Json1 };
        PQWrite(data2, 1);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(1) });

        StopSession(ReadActorId2, source);
        Runtime.GrabEdgeEvent<TEvMockPqEvents::TEvCreateSession>(PqGatewayNotifier, TDuration::Seconds(GrabTimeoutSec));
        MockReadSession = MockPqGateway->ExtractReadSession(TopicPath);
        MockReadSession->AddStartSessionEvent(42);

        std::vector<TString> data3 = { Json4 };
        PQWrite(data3, 4);
        ExpectMessageBatch(ReadActorId1, { JsonMessage(4) });

        PassAway();
    }

    Y_UNIT_TEST_F(WrongJson, TRealTopicFixture) {
        const TString topicName = "wrong_json";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource(false, DefaultPqConsumer, true);
        StartSession(ReadActorId1, source);

        auto writeRead = [&](const std::vector<TString>& input, const TList<TRow>& output) {
            PQWrite(input);
            if (output.empty()) {
                return;
            }
            ExpectMessageBatch(ReadActorId1, output);
        };

        auto test = [&](const TString& wrongJson) {
            writeRead({ wrongJson }, {});
            Sleep(TDuration::MilliSeconds(100));
            writeRead({ Json1, wrongJson, Json3 }, { JsonMessage(1), JsonMessage(3) });
            writeRead({ wrongJson, Json2, Json3 }, { JsonMessage(2), JsonMessage(3) });
            writeRead({ Json1, Json2, wrongJson }, { JsonMessage(1), JsonMessage(2) });
            writeRead({ Json1, wrongJson, wrongJson, Json3 }, { JsonMessage(1), JsonMessage(3) });
        };

        test("wrong");   // not json
        test("{\"dt\":100,\"value\"}");   // empty value
        test("{\"dt\":100}");   // no field
        test("{\"dt\":400,\"value\":777}");   // wrong value type
        test("{}\x80");
        test("}");
        test("{");
        writeRead({ "{\"dt\":100}", "{}\x80", Json3 }, { JsonMessage(3) });
        writeRead({ Json1 + Json1 }, { JsonMessage(1), JsonMessage(1) });   // two JSON rows in one topic message
        PassAway();
    }

    Y_UNIT_TEST_F(WrongJsonOffset, TRealTopicFixture) {
        const TString topicName = "wrong_json_offset";
        PQCreateStream(topicName);
        Init(topicName);
        auto source = BuildSource(false, DefaultPqConsumer, true);
        StartSession(ReadActorId1, source);

        TString wrongJson{ "wrong" };
        PQWrite({ Json1, wrongJson, wrongJson, Json3 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(1), JsonMessage(3) }, true, { 0, 3 });
        PassAway();
    }

    Y_UNIT_TEST_F(LongCompilation, TRealTopicFixture) {
        const TString topicName = "long_compilation";
        PQCreateStream(topicName);
        Init(topicName, std::numeric_limits<ui64>::max(), 5, TDuration::Seconds(2), 4000);
        auto source = BuildSource();
        const std::vector<TString> data = { Json1, Json2, Json3 };
        PQWrite(data);

        StartSession(ReadActorId1, source, 1);
        ExpectNewDataArrived({ ReadActorId1 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(2), JsonMessage(3) }, false);

        StartSession(ReadActorId2, source, 1);

        const std::vector<TString> data2 = { Json4 };
        PQWrite(data2);

        ExpectNewDataArrived({ ReadActorId1, ReadActorId2 });
        ExpectMessageBatch(ReadActorId1, { JsonMessage(4) }, false);
        ExpectMessageBatch(ReadActorId2, { JsonMessage(2), JsonMessage(3), JsonMessage(4) }, false);

        StopSession(ReadActorId1, source);
        StopSession(ReadActorId2, source);
    }

    Y_UNIT_TEST_F(SendSessionErrorAfterFatalError, TRealTopicFixture) {
        const TString topicName = "fatal_error";
        Init(topicName);
        auto source = BuildSource();
        StartSession(ReadActorId1, source);
        ExpectSessionError(ReadActorId1, EStatusId::SCHEME_ERROR, "no path");

        StartSession(ReadActorId2, source, Nothing(), true, 23);

        ExpectSessionError(ReadActorId2, EStatusId::SCHEME_ERROR, "no path");
    }
}

}   // namespace NFq::NRowDispatcher::NTests
